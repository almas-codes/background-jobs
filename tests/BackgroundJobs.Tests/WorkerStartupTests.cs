using BackgroundJobs.Abstractions;
using BackgroundJobs.Core;
using BackgroundJobs.Storage.InMemory;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>Startup wiring: default server id, DI registration, and an end-to-end run of the hosted worker.</summary>
public class WorkerStartupTests
{
    /// <summary>Each server gets its own id in the form <c>machine:pid:random</c>, at most 48 characters.</summary>
    [Fact]
    public void DefaultServerIdIsUniquePerInstanceAndAtMost48Characters()
    {
        var first  = new BackgroundJobServerOptions().ServerId;
        var second = new BackgroundJobServerOptions().ServerId;

        first.Should().NotBe(second);
        first.Length.Should().BeLessThanOrEqualTo(48);
        first.Should().MatchRegex(@"^[^:]+:\d+:[0-9a-f]{12}$");
    }

    /// <summary>With in-memory storage registered, the client and storage resolve from DI.</summary>
    [Fact]
    public void AddBackgroundJobsWithInMemoryStorageResolvesClientAndStorage()
    {
        var services = new ServiceCollection();
        services.AddBackgroundJobs(jobs => jobs.UseInMemoryStorage());
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<IJobStorage>().Should().BeOfType<InMemoryJobStorage>();
        provider.GetRequiredService<IJobClient>().Should().BeOfType<BackgroundJobClient>();
    }

    /// <summary>Without a storage provider the app fails with a clear message when storage is first used.</summary>
    [Fact]
    public void AddBackgroundJobsWithoutStorageFailsWhenStorageIsResolved()
    {
        var services = new ServiceCollection();
        services.AddBackgroundJobs();
        using var provider = services.BuildServiceProvider();

        var act = () => provider.GetRequiredService<IJobStorage>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*No job storage configured*");
    }

    /// <summary>Options set in <c>Configure</c> reach the worker's options.</summary>
    [Fact]
    public void ConfigureAppliesServerOptions()
    {
        var services = new ServiceCollection();
        services.AddBackgroundJobs(jobs =>
        {
            jobs.UseInMemoryStorage();
            jobs.Configure(o => o.Queues = ["emails"]);
        });
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<IOptions<BackgroundJobServerOptions>>().Value.Queues.Should().Equal("emails");
    }

    /// <summary>The hosted worker starts, runs a due job, marks it Succeeded, and stops cleanly.</summary>
    [Fact]
    public async Task HostedWorkerRunsDueJobAndStopsCleanly()
    {
        var services = new ServiceCollection();
        services.AddBackgroundJobs(jobs =>
        {
            jobs.UseInMemoryStorage();
            jobs.Configure(o => o.PollingInterval = TimeSpan.FromMilliseconds(50));
        });
        services.AddSingleton(typeof(Microsoft.Extensions.Logging.ILogger<>), typeof(Microsoft.Extensions.Logging.Abstractions.NullLogger<>));
        services.AddSingleton<RunCounter>();
        services.AddScoped<RecordingJob>();
        using var provider = services.BuildServiceProvider();

        var jobId = provider.GetRequiredService<IJobClient>()
            .Enqueue<RecordingJob>(x => x.ExecuteAsync(CancellationToken.None));
        var worker = provider.GetServices<IHostedService>().OfType<BackgroundJobServerHostedService>().Single();
        var counter = provider.GetRequiredService<RunCounter>();

        await worker.StartAsync(CancellationToken.None);
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (counter.Runs == 0 && DateTimeOffset.UtcNow < deadline)
            await Task.Delay(20);
        await worker.StopAsync(CancellationToken.None);

        counter.Runs.Should().Be(1);
        (await provider.GetRequiredService<IJobStorage>().GetAsync(jobId))!.Status
            .Should().Be(JobStatus.Succeeded);
    }
}

/// <summary>Counts job runs. Registered as a singleton so the job and the test share one counter.</summary>
public sealed class RunCounter
{
    private int _runs;

    /// <summary>Number of completed runs.</summary>
    public int Runs => Volatile.Read(ref _runs);

    /// <summary>Records one completed run.</summary>
    public void Increment() => Interlocked.Increment(ref _runs);
}

/// <summary>Job used by the worker test: reports each run to <see cref="RunCounter"/>.</summary>
public sealed class RecordingJob(RunCounter counter)
{
    /// <summary>Records a run.</summary>
    public Task ExecuteAsync(CancellationToken cancellationToken)
    {
        counter.Increment();
        return Task.CompletedTask;
    }
}
