using BackgroundJobs.Abstractions;
using BackgroundJobs.Core;
using BackgroundJobs.Storage.InMemory;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>The hosted worker under failure: storage outages, lost leases, and shutdown.</summary>
public class WorkerFailureTests
{
    /// <summary>
    /// Lease renewal throws (database outage). Each attempt must still free its worker slot, so with one
    /// worker all three jobs run instead of dispatch stopping after the first.
    /// </summary>
    [Fact]
    public async Task HeartbeatFailureDoesNotLeakWorkerSlot()
    {
        var storage = new HookedStorage { Renew = _ => throw new InvalidOperationException("database is down") };
        using var provider = BuildProvider(storage, o => o.LeaseDuration = TimeSpan.FromMilliseconds(60));
        var client = provider.GetRequiredService<IJobClient>();
        for (var i = 0; i < 3; i++)
            client.Enqueue<WaitingJob>(x => x.ExecuteAsync(150, CancellationToken.None));
        var worker = Worker(provider);

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(async () => (await storage.GetStatsAsync()).Succeeded == 3);
        await worker.StopAsync(CancellationToken.None);

        (await storage.GetStatsAsync()).Succeeded.Should().Be(3);
    }

    /// <summary>
    /// worker-a stalls past its lease and worker-b re-claims the job. worker-a's heartbeat is refused, so
    /// its job is cancelled and its outcome is not written: the job stays with worker-b, untouched.
    /// </summary>
    [Fact]
    public async Task LostLeaseCancelsJobAndDoesNotWriteOutcome()
    {
        var storage = new HookedStorage();
        storage.Renew = async job =>
        {
            await Task.Delay(100); // past worker-a's 60 ms lease
            await storage.Inner.ClaimDueJobsAsync(["default"], 10, "worker-b", TimeSpan.FromMinutes(5));
            return await storage.Inner.RenewLeaseAsync(job, TimeSpan.FromMinutes(5));
        };
        using var provider = BuildProvider(storage, o =>
        {
            o.ServerId      = "worker-a";
            o.LeaseDuration = TimeSpan.FromMilliseconds(60);
        });
        var jobId = provider.GetRequiredService<IJobClient>()
            .Enqueue<WaitingJob>(x => x.ExecuteAsync(5000, CancellationToken.None));
        var probe = provider.GetRequiredService<JobProbe>();
        var worker = Worker(provider);

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => Task.FromResult(probe.Cancelled == 1));
        await worker.StopAsync(CancellationToken.None);

        probe.Cancelled.Should().Be(1, "losing the lease must cancel the running job");
        var stored = await storage.GetAsync(jobId);
        stored!.ClaimedBy.Should().Be("worker-b");
        stored.Status.Should().Be(JobStatus.Processing, "worker-a must not overwrite worker-b's job");
        stored.RetryCount.Should().Be(1, "worker-b's re-claim counts one attempt; worker-a adds nothing");
        stored.LastError.Should().BeNull();
    }

    /// <summary>A graceful shutdown hands a running job back as Scheduled without counting a failed attempt.</summary>
    [Fact]
    public async Task ShutdownReleasesRunningJobWithoutCountingAnAttempt()
    {
        var storage = new HookedStorage();
        using var provider = BuildProvider(storage, _ => { });
        var jobId = provider.GetRequiredService<IJobClient>()
            .Enqueue<WaitingJob>(x => x.ExecuteAsync(60_000, CancellationToken.None));
        var probe = provider.GetRequiredService<JobProbe>();
        var worker = Worker(provider);

        await worker.StartAsync(CancellationToken.None);
        await WaitUntilAsync(() => Task.FromResult(probe.Started == 1));
        await worker.StopAsync(CancellationToken.None); // returns only after the job has been released

        var stored = await storage.GetAsync(jobId);
        stored!.Status.Should().Be(JobStatus.Scheduled);
        stored.RetryCount.Should().Be(0);
        stored.LastError.Should().BeNull();
    }

    private static ServiceProvider BuildProvider(IJobStorage storage, Action<BackgroundJobServerOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddBackgroundJobs(jobs =>
        {
            jobs.Services.AddSingleton(storage);
            jobs.Configure(o =>
            {
                o.WorkerCount     = 1;
                o.PollingInterval = TimeSpan.FromMilliseconds(20);
                configure(o);
            });
        });
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<JobProbe>();
        services.AddScoped<WaitingJob>();
        return services.BuildServiceProvider();
    }

    private static BackgroundJobServerHostedService Worker(IServiceProvider provider) =>
        provider.GetServices<IHostedService>().OfType<BackgroundJobServerHostedService>().Single();

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (!await condition() && DateTimeOffset.UtcNow < deadline)
            await Task.Delay(20);
    }
}

/// <summary>Records job starts and cancellations. A singleton shared by the job and the test.</summary>
public sealed class JobProbe
{
    private int _started;
    private int _cancelled;

    /// <summary>Number of attempts that started.</summary>
    public int Started => Volatile.Read(ref _started);

    /// <summary>Number of attempts that saw their token cancelled.</summary>
    public int Cancelled => Volatile.Read(ref _cancelled);

    internal void OnStarted() => Interlocked.Increment(ref _started);

    internal void OnCancelled() => Interlocked.Increment(ref _cancelled);
}

/// <summary>A job that waits for the given time, or until it is cancelled.</summary>
public sealed class WaitingJob(JobProbe probe)
{
    /// <summary>Waits <paramref name="milliseconds"/>, reporting the start and any cancellation.</summary>
    public async Task ExecuteAsync(int milliseconds, CancellationToken cancellationToken)
    {
        probe.OnStarted();
        try
        {
            await Task.Delay(milliseconds, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            probe.OnCancelled();
            throw;
        }
    }
}

/// <summary>In-memory storage whose lease renewal can be replaced by a test hook.</summary>
internal sealed class HookedStorage : IJobStorage
{
    public InMemoryJobStorage Inner { get; } = new();

    /// <summary>Replaces <see cref="RenewLeaseAsync"/> when set.</summary>
    public Func<JobRecord, Task<bool>>? Renew { get; set; }

    public Task<bool> RenewLeaseAsync(JobRecord job, TimeSpan leaseDuration, CancellationToken ct = default) =>
        Renew is null ? Inner.RenewLeaseAsync(job, leaseDuration, ct) : Renew(job);

    public Task<string> CreateAsync(JobRecord job, CancellationToken ct = default) => Inner.CreateAsync(job, ct);
    public Task<JobRecord?> GetAsync(string jobId, CancellationToken ct = default) => Inner.GetAsync(jobId, ct);
    public Task<IReadOnlyList<JobRecord>> ClaimDueJobsAsync(string[] queues, int batchSize, string serverId, TimeSpan leaseDuration, CancellationToken ct = default)
        => Inner.ClaimDueJobsAsync(queues, batchSize, serverId, leaseDuration, ct);
    public Task<bool> UpdateAsync(JobRecord job, CancellationToken ct = default) => Inner.UpdateAsync(job, ct);
    public Task<bool> DeleteAsync(string jobId, CancellationToken ct = default) => Inner.DeleteAsync(jobId, ct);
    public Task<bool> MoveToDeadLetterAsync(JobRecord job, CancellationToken ct = default) => Inner.MoveToDeadLetterAsync(job, ct);
    public Task UpsertRecurringJobAsync(RecurringJobDefinition definition, CancellationToken ct = default) => Inner.UpsertRecurringJobAsync(definition, ct);
    public Task RemoveRecurringJobAsync(string recurringJobId, CancellationToken ct = default) => Inner.RemoveRecurringJobAsync(recurringJobId, ct);
    public Task<IReadOnlyList<RecurringJobDefinition>> GetDueRecurringJobsAsync(DateTimeOffset now, CancellationToken ct = default) => Inner.GetDueRecurringJobsAsync(now, ct);
    public Task UpdateRecurringJobRunAsync(string recurringJobId, DateTimeOffset lastRun, DateTimeOffset nextRun, CancellationToken ct = default)
        => Inner.UpdateRecurringJobRunAsync(recurringJobId, lastRun, nextRun, ct);
    public Task<bool> TryClaimRecurringRunAsync(string recurringJobId, DateTimeOffset now, DateTimeOffset nextRun, JobRecord job, CancellationToken ct = default)
        => Inner.TryClaimRecurringRunAsync(recurringJobId, now, nextRun, job, ct);
    public Task<JobStorageStats> GetStatsAsync(CancellationToken ct = default) => Inner.GetStatsAsync(ct);
    public Task<IReadOnlyList<JobRecord>> GetJobsAsync(JobStatus? status, int skip, int take, CancellationToken ct = default) => Inner.GetJobsAsync(status, skip, take, ct);
}
