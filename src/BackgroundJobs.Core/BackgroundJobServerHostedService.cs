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

    /// <summary>
    /// Stops polling and cancels running jobs, which hand their claims back. Then waits for them to finish
    /// (by taking every worker slot), for no longer than the host allows.
    /// </summary>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        try
        {
            for (var i = 0; i < _opts.WorkerCount; i++)
                await GlobalLimiter.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            // The host's shutdown timeout ran out; jobs still running are re-claimed after their lease expires.
        }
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

    // Hands a claimed job back as Scheduled without counting an attempt. ClaimedBy and LeaseToken stay
    // on the record: they are the claim this (fenced) write is checked against.
    private async Task ReleaseClaimAsync(JobRecord job)
    {
        job.Status = JobStatus.Scheduled;
        await storage.UpdateAsync(job, CancellationToken.None);
    }

    private SemaphoreSlim GetLimiterFor(string queue) => _queueLimiters.GetOrAdd(queue, q =>
        new SemaphoreSlim(_opts.QueueConcurrencyLimits.GetValueOrDefault(q, _opts.WorkerCount)));

    // Runs one claimed job. Its worker slots are released whatever happens, so a storage outage
    // can never leak a slot and slowly stop dispatching.
    private async Task ExecuteJobAsync(JobRecord job, SemaphoreSlim queueLimiter, CancellationToken serverStopping)
    {
        try
        {
            await RunAttemptAsync(job, serverStopping);
        }
        catch (Exception ex)
        {
            // A storage write failed. The lease runs out and another worker re-claims the job.
            LogAttemptError(logger, ex, job.Id);
        }
        finally
        {
            queueLimiter.Release();
            GlobalLimiter.Release();
        }
    }

    private async Task RunAttemptAsync(JobRecord job, CancellationToken serverStopping)
    {
        // The job's token fires on shutdown, on IJobClient.Cancel, or when the heartbeat finds the lease lost.
        using var leaseLost = new CancellationTokenSource();
        using var jobCts = CancellationTokenSource.CreateLinkedTokenSource(serverStopping, leaseLost.Token);
        cancellations.Register(job.Id, jobCts);

        // Keep the lease alive while the job runs, so long jobs are never mistaken for orphans.
        using var heartbeatCts = new CancellationTokenSource();
        var heartbeat = RenewLeaseWhileRunningAsync(job, leaseLost, heartbeatCts.Token);

        using var activity = JobDiagnostics.ActivitySource.StartActivity("job.execute");
        activity?.SetTag("job.id",    job.Id);
        activity?.SetTag("job.type",  job.TypeName);
        activity?.SetTag("job.queue", job.Queue);

        var sw = Stopwatch.StartNew();
        try
        {
            job.Status    = JobStatus.Processing;
            job.StartedAt = DateTimeOffset.UtcNow;
            if (!await SaveOutcomeAsync(job, leaseLost.Token)) return;

            await activator.ExecuteAsync(job, jobCts.Token);

            job.Status      = JobStatus.Succeeded;
            job.CompletedAt = DateTimeOffset.UtcNow;
            if (!await SaveOutcomeAsync(job, leaseLost.Token)) return;
            JobDiagnostics.JobsSucceeded.Add(1);
            LogJobSucceeded(logger, job.Id, sw.ElapsedMilliseconds);
        }
        catch (Exception) when (leaseLost.IsCancellationRequested)
        {
            // Another worker owns the job now; its result is the one that counts.
            LogOutcomeDiscarded(logger, job.Id);
        }
        catch (OperationCanceledException) when (serverStopping.IsCancellationRequested)
        {
            // Shutdown is not a failure: hand the job back without counting an attempt.
            await ReleaseClaimAsync(job);
            LogJobReleased(logger, job.Id);
        }
        catch (OperationCanceledException) when (jobCts.IsCancellationRequested)
        {
            job.Status    = JobStatus.Deleted;
            job.LastError = "Cancelled by request";
            if (await SaveOutcomeAsync(job, leaseLost.Token)) LogJobCancelled(logger, job.Id);
        }
        catch (Exception ex)
        {
            job.RetryCount++;
            job.LastError = ex.ToString();
            JobDiagnostics.JobsFailed.Add(1);

            if (job.RetryCount > job.MaxRetries)
            {
                job.Status = JobStatus.DeadLetter;
                if (!await SaveOutcomeAsync(job, leaseLost.Token)) return;
                JobDiagnostics.JobsDeadLettered.Add(1);
                LogJobDeadLettered(logger, ex, job.Id, job.RetryCount);
            }
            else
            {
                job.Status      = JobStatus.AwaitingRetry;
                job.ScheduledAt = DateTimeOffset.UtcNow + RetryBackoffCalculator.GetDelay(job.RetryCount);
                if (!await SaveOutcomeAsync(job, leaseLost.Token)) return;
                LogJobRetrying(logger, ex, job.Id, job.RetryCount, job.MaxRetries, job.ScheduledAt);
            }
        }
        finally
        {
            await heartbeatCts.CancelAsync();
            await heartbeat; // never throws: the heartbeat handles its own errors

            sw.Stop();
            JobDiagnostics.JobDuration.Record(sw.Elapsed.TotalMilliseconds);
            cancellations.Unregister(job.Id);
        }
    }

    // Writes the job's state under this worker's claim. Returns false, and writes nothing, when the lease
    // was lost: either the heartbeat noticed, or the fenced write found another worker's claim.
    private async Task<bool> SaveOutcomeAsync(JobRecord job, CancellationToken leaseLost)
    {
        var saved = !leaseLost.IsCancellationRequested && (job.Status == JobStatus.DeadLetter
            ? await storage.MoveToDeadLetterAsync(job, CancellationToken.None)
            : await storage.UpdateAsync(job, CancellationToken.None));
        if (!saved) LogOutcomeDiscarded(logger, job.Id);
        return saved;
    }

    // Renews this job's lease every third of the lease duration until cancelled.
    // A failed renewal (for example the database is down) is logged and retried on the next tick.
    // A refused renewal means another worker re-claimed the job: cancel this attempt and stop.
    private async Task RenewLeaseWhileRunningAsync(JobRecord job, CancellationTokenSource leaseLost, CancellationToken ct)
    {
        var period = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(1).Ticks, _opts.LeaseDuration.Ticks / 3));
        using var timer = new PeriodicTimer(period);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                bool renewed;
                try
                {
                    renewed = await storage.RenewLeaseAsync(job, _opts.LeaseDuration, CancellationToken.None);
                }
                catch (Exception ex)
                {
                    LogHeartbeatFailed(logger, ex, job.Id);
                    continue;
                }

                if (!renewed)
                {
                    LogLeaseLost(logger, job.Id);
                    await leaseLost.CancelAsync();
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

            var job = new JobRecord
            {
                TypeName           = def.TypeName,
                MethodName         = def.MethodName,
                ParameterTypeNames = def.ParameterTypeNames,
                ArgumentsJson      = def.ArgumentsJson,
                Queue              = def.Queue,
                RecurringJobId     = def.Id,
                ScheduledAt        = now
            };

            // Claim the run and create its job in one atomic step. With several servers polling, only one
            // wins; the others see it is no longer due and skip it. If the insert fails, the run stays due.
            if (!await storage.TryClaimRecurringRunAsync(def.Id, now, next, job, stoppingToken)) continue;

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

    [LoggerMessage(Level = LogLevel.Warning, Message = "Lease for job {JobId} was re-claimed by another worker; cancelling this attempt")]
    private static partial void LogLeaseLost(ILogger logger, string jobId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Lease renewal for job {JobId} failed; retrying on the next heartbeat")]
    private static partial void LogHeartbeatFailed(ILogger logger, Exception exception, string jobId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Job {JobId} lost its lease; this worker's result was not saved")]
    private static partial void LogOutcomeDiscarded(ILogger logger, string jobId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Job {JobId} released on shutdown; it will run again without counting an attempt")]
    private static partial void LogJobReleased(ILogger logger, string jobId);

    [LoggerMessage(Level = LogLevel.Error, Message = "Could not save the state of job {JobId}; its lease will expire and it will be re-claimed")]
    private static partial void LogAttemptError(ILogger logger, Exception exception, string jobId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Recurring job {JobId} triggered, next at {Next}")]
    private static partial void LogRecurringTriggered(ILogger logger, string jobId, DateTimeOffset next);
}
