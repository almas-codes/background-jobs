using System.Collections.Concurrent;
using System.Diagnostics;
using BackgroundJobs.Abstractions;
using Cronos;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace BackgroundJobs.Core;

/// <summary>
/// The engine. Runs as a hosted service, polls storage for due jobs, dispatches them
/// with concurrency-aware semaphores, handles retry/backoff/dead-letter, and fires
/// recurring jobs on their cron schedules.
/// </summary>
public sealed partial class BackgroundJobServerHostedService(
    IJobStorage storage,
    JobActivator activator,
    JobCancellationRegistry cancellations,
    IOptions<BackgroundJobServerOptions> options,
    ILogger<BackgroundJobServerHostedService> logger) : BackgroundService
{
    private readonly BackgroundJobServerOptions _opts = options.Value;
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _queueLimiters = new();
    private SemaphoreSlim? _globalLimiter;
    private SemaphoreSlim GlobalLimiter => _globalLimiter ??= new SemaphoreSlim(_opts.WorkerCount);

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        LogServerStarted(logger, _opts.ServerId, _opts.WorkerCount);

        using var timer = new PeriodicTimer(_opts.PollingInterval);
        do
        {
            try
            {
                await DispatchDueJobsAsync(stoppingToken);
                await ProcessRecurringJobsAsync(stoppingToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                LogMainLoopError(logger, ex);
            }
        } while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    private async Task DispatchDueJobsAsync(CancellationToken stoppingToken)
    {
        if (GlobalLimiter.CurrentCount == 0) return;

        var claimed = await storage.ClaimDueJobsAsync(
            _opts.Queues, _opts.BatchSize, _opts.ServerId, _opts.LeaseDuration, stoppingToken);

        foreach (var job in claimed.OrderByDescending(j => j.Priority).ThenBy(j => j.ScheduledAt))
        {
            var limiter = GetLimiterFor(job.Queue);
            if (!await TryAcquireSlotsAsync(limiter, stoppingToken))
            {
                // No free slot: hand the claim back so the job is runnable again, instead of
                // leaving it leased to this server until the lease expires.
                await ReleaseClaimAsync(job);
                continue;
            }
            _ = ExecuteJobAsync(job, limiter, stoppingToken);
        }
    }

    private async Task<bool> TryAcquireSlotsAsync(SemaphoreSlim queueLimiter, CancellationToken stoppingToken)
    {
        if (!await GlobalLimiter.WaitAsync(0, stoppingToken)) return false;
        if (await queueLimiter.WaitAsync(0, stoppingToken)) return true;
        GlobalLimiter.Release();
        return false;
    }

    private async Task ReleaseClaimAsync(JobRecord job)
    {
        job.Status         = JobStatus.Scheduled;
        job.ClaimedBy      = null;
        job.LeaseExpiresAt = null;
        await storage.UpdateAsync(job, CancellationToken.None);
    }

    private SemaphoreSlim GetLimiterFor(string queue) => _queueLimiters.GetOrAdd(queue, q =>
        new SemaphoreSlim(_opts.QueueConcurrencyLimits.GetValueOrDefault(q, _opts.WorkerCount)));

    private async Task ExecuteJobAsync(JobRecord job, SemaphoreSlim queueLimiter, CancellationToken serverStopping)
    {
        using var jobCts = CancellationTokenSource.CreateLinkedTokenSource(serverStopping);
        cancellations.Register(job.Id, jobCts);

        job.Status    = JobStatus.Processing;
        job.StartedAt = DateTimeOffset.UtcNow;
        await storage.UpdateAsync(job, CancellationToken.None);

        // Keep the lease alive while the job runs, so long jobs are never mistaken for orphans.
        using var heartbeatCts = CancellationTokenSource.CreateLinkedTokenSource(serverStopping);
        var heartbeat = RenewLeaseWhileRunningAsync(job.Id, heartbeatCts.Token);

        using var activity = JobDiagnostics.ActivitySource.StartActivity("job.execute");
        activity?.SetTag("job.id",    job.Id);
        activity?.SetTag("job.type",  job.TypeName);
        activity?.SetTag("job.queue", job.Queue);

        var sw = Stopwatch.StartNew();
        try
        {
            await activator.ExecuteAsync(job, jobCts.Token);

            job.Status      = JobStatus.Succeeded;
            job.CompletedAt = DateTimeOffset.UtcNow;
            await storage.UpdateAsync(job, CancellationToken.None);
            JobDiagnostics.JobsSucceeded.Add(1);
            LogJobSucceeded(logger, job.Id, sw.ElapsedMilliseconds);
        }
        catch (OperationCanceledException) when (jobCts.IsCancellationRequested && !serverStopping.IsCancellationRequested)
        {
            job.Status    = JobStatus.Deleted;
            job.LastError = "Cancelled by request";
            await storage.UpdateAsync(job, CancellationToken.None);
            LogJobCancelled(logger, job.Id);
        }
        catch (Exception ex)
        {
            job.RetryCount++;
            job.LastError = ex.ToString();
            JobDiagnostics.JobsFailed.Add(1);

            if (job.RetryCount > job.MaxRetries)
            {
                job.Status = JobStatus.DeadLetter;
                await storage.MoveToDeadLetterAsync(job, CancellationToken.None);
                JobDiagnostics.JobsDeadLettered.Add(1);
                LogJobDeadLettered(logger, ex, job.Id, job.RetryCount);
            }
            else
            {
                job.Status      = JobStatus.AwaitingRetry;
                job.ScheduledAt = DateTimeOffset.UtcNow + RetryBackoffCalculator.GetDelay(job.RetryCount);
                await storage.UpdateAsync(job, CancellationToken.None);
                LogJobRetrying(logger, ex, job.Id, job.RetryCount, job.MaxRetries, job.ScheduledAt);
            }
        }
        finally
        {
            heartbeatCts.Cancel();
            await heartbeat;

            sw.Stop();
            JobDiagnostics.JobDuration.Record(sw.Elapsed.TotalMilliseconds);
            cancellations.Unregister(job.Id);
            queueLimiter.Release();
            GlobalLimiter.Release();
        }
    }

    // Renews this job's lease every third of the lease duration until cancelled.
    // If a renewal is refused, another worker has re-claimed the job; we stop renewing and log it.
    private async Task RenewLeaseWhileRunningAsync(string jobId, CancellationToken ct)
    {
        var period = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(1).Ticks, _opts.LeaseDuration.Ticks / 3));
        using var timer = new PeriodicTimer(period);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (!await storage.RenewLeaseAsync(jobId, _opts.ServerId, _opts.LeaseDuration, CancellationToken.None))
                {
                    LogLeaseLost(logger, jobId);
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Job finished; the heartbeat stops normally.
        }
    }

    private async Task ProcessRecurringJobsAsync(CancellationToken stoppingToken)
    {
        var now = DateTimeOffset.UtcNow;
        var due = await storage.GetDueRecurringJobsAsync(now, stoppingToken);

        foreach (var def in due)
        {
            var cron = CronExpression.Parse(def.CronExpression, CronFormat.Standard);
            var tz   = TimeZoneInfo.FindSystemTimeZoneById(def.TimeZoneId);
            var next = cron.GetNextOccurrence(now, tz) ?? now.AddMinutes(1);

            // Claim the run first. With several servers polling, only the one whose update matches
            // creates the job; the others see it is no longer due and skip it.
            if (!await storage.TryClaimRecurringRunAsync(def.Id, now, next, stoppingToken)) continue;

            await storage.CreateAsync(new JobRecord
            {
                TypeName           = def.TypeName,
                MethodName         = def.MethodName,
                ParameterTypeNames = def.ParameterTypeNames,
                ArgumentsJson      = def.ArgumentsJson,
                Queue              = def.Queue,
                RecurringJobId     = def.Id,
                ScheduledAt        = now
            }, stoppingToken);

            LogRecurringTriggered(logger, def.Id, next);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "BackgroundJobs server {ServerId} started with {Workers} workers")]
    private static partial void LogServerStarted(ILogger logger, string serverId, int workers);

    [LoggerMessage(Level = LogLevel.Error, Message = "Unhandled error in BackgroundJobs main loop")]
    private static partial void LogMainLoopError(ILogger logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Information, Message = "Job {JobId} succeeded in {Ms}ms")]
    private static partial void LogJobSucceeded(ILogger logger, string jobId, long ms);

    [LoggerMessage(Level = LogLevel.Information, Message = "Job {JobId} cancelled")]
    private static partial void LogJobCancelled(ILogger logger, string jobId);

    [LoggerMessage(Level = LogLevel.Error, Message = "Job {JobId} moved to DEAD-LETTER after {Retries} attempts")]
    private static partial void LogJobDeadLettered(ILogger logger, Exception exception, string jobId, int retries);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Job {JobId} failed (attempt {Retry}/{Max}), retrying at {At}")]
    private static partial void LogJobRetrying(ILogger logger, Exception exception, string jobId, int retry, int max, DateTimeOffset at);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Lease for job {JobId} was re-claimed by another worker; stopping heartbeat")]
    private static partial void LogLeaseLost(ILogger logger, string jobId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Recurring job {JobId} triggered, next at {Next}")]
    private static partial void LogRecurringTriggered(ILogger logger, string jobId, DateTimeOffset next);
}
