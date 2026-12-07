using BackgroundJobs.Abstractions;
using BackgroundJobs.Core;
using Microsoft.Extensions.DependencyInjection;

namespace BackgroundJobs.Storage.InMemory;

/// <summary>
/// Thread-safe in-memory storage. Perfect for development and testing.
/// For production use PostgreSQL or SQL Server.
/// </summary>
/// <remarks>
/// Like a database, the store never hands out the records it keeps: every read returns a copy and every
/// write copies the caller's values in. All access goes through one lock, so a reader never sees a
/// half-updated job and every check-then-write (claim, idempotent enqueue, fenced update) is atomic.
/// </remarks>
public sealed class InMemoryJobStorage : IJobStorage
{
    private readonly Dictionary<string, JobRecord> _jobs = [];
    private readonly Dictionary<string, RecurringJobDefinition> _recurring = [];
    private readonly Lock _lock = new();

    private const string PoisonReason = "Lease expired too many times; the job may be crashing its worker.";

    /// <inheritdoc />
    public Task<string> CreateAsync(JobRecord job, CancellationToken ct = default)
    {
        lock (_lock)
        {
            // Like PostgreSQL's UNIQUE constraint: a key stays taken for as long as its job exists,
            // whatever its status (dead-lettered included).
            if (job.IdempotencyKey is not null)
            {
                var existing = _jobs.Values.FirstOrDefault(j => j.IdempotencyKey == job.IdempotencyKey);
                if (existing is not null)
                    return Task.FromResult(existing.Id);
            }
            _jobs[job.Id] = Copy(job);
            return Task.FromResult(job.Id);
        }
    }

    /// <inheritdoc />
    public Task<JobRecord?> GetAsync(string jobId, CancellationToken ct = default)
    {
        lock (_lock)
            return Task.FromResult(_jobs.TryGetValue(jobId, out var job) ? Copy(job) : null);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<JobRecord>> ClaimDueJobsAsync(
        string[] queues, int batchSize, string serverId, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        // The lock ensures no two concurrent pollers claim the same job (mirrors SKIP LOCKED semantics).
        var now = DateTimeOffset.UtcNow;
        lock (_lock)
        {
            var due = _jobs.Values
                .Where(j => queues.Contains(j.Queue) && IsClaimable(j, now))
                .OrderByDescending(j => j.Priority)
                .ThenBy(j => j.ScheduledAt)
                .Take(batchSize)
                .ToList();

            foreach (var job in due)
            {
                // A re-claim (lease expired while Processing) counts as an attempt: the job may be
                // crashing its worker. Past MaxRetries it is dead-lettered instead of run again.
                if (job.Status == JobStatus.Processing && ++job.RetryCount > job.MaxRetries)
                {
                    job.Status    = JobStatus.DeadLetter;
                    job.LastError = PoisonReason;
                    continue;
                }
                job.Status         = JobStatus.Processing;
                job.ClaimedBy      = serverId;
                job.LeaseExpiresAt = now + leaseDuration;
                job.LeaseToken     = Guid.NewGuid();
            }

            return Task.FromResult<IReadOnlyList<JobRecord>>(
                due.Where(j => j.Status == JobStatus.Processing).Select(Copy).ToList());
        }
    }

    /// <inheritdoc />
    public Task<bool> RenewLeaseAsync(JobRecord job, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        lock (_lock)
        {
            if (!_jobs.TryGetValue(job.Id, out var stored) || !HoldsLease(stored, job))
                return Task.FromResult(false);

            stored.LeaseExpiresAt = DateTimeOffset.UtcNow + leaseDuration;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task<bool> UpdateAsync(JobRecord job, CancellationToken ct = default)
    {
        lock (_lock)
        {
            if (!_jobs.TryGetValue(job.Id, out var stored)) return Task.FromResult(false);
            if (job.LeaseToken is not null && !HoldsLease(stored, job)) return Task.FromResult(false);

            // The same fields the PostgreSQL store writes; the claim fields belong to ClaimDueJobsAsync.
            stored.Status      = job.Status;
            stored.StartedAt   = job.StartedAt;
            stored.CompletedAt = job.CompletedAt;
            stored.RetryCount  = job.RetryCount;
            stored.LastError   = job.LastError;
            stored.ScheduledAt = job.ScheduledAt;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task<bool> DeleteAsync(string jobId, CancellationToken ct = default)
    {
        lock (_lock)
            return Task.FromResult(_jobs.Remove(jobId));
    }

    /// <inheritdoc />
    public Task<bool> MoveToDeadLetterAsync(JobRecord job, CancellationToken ct = default)
    {
        job.Status = JobStatus.DeadLetter;
        return UpdateAsync(job, ct);
    }

    /// <inheritdoc />
    public Task UpsertRecurringJobAsync(RecurringJobDefinition definition, CancellationToken ct = default)
    {
        lock (_lock)
        {
            var copy = Copy(definition);
            // Re-registering an unchanged schedule (every app start) keeps the stored next run.
            if (_recurring.TryGetValue(definition.Id, out var existing)
                && existing.CronExpression == definition.CronExpression
                && existing.TimeZoneId == definition.TimeZoneId)
            {
                copy.NextRunAt = existing.NextRunAt;
                copy.LastRunAt = existing.LastRunAt;
            }
            _recurring[definition.Id] = copy;
            return Task.CompletedTask;
        }
    }

    /// <inheritdoc />
    public Task RemoveRecurringJobAsync(string recurringJobId, CancellationToken ct = default)
    {
        lock (_lock)
            _recurring.Remove(recurringJobId);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<RecurringJobDefinition>> GetDueRecurringJobsAsync(DateTimeOffset now, CancellationToken ct = default)
    {
        lock (_lock)
            return Task.FromResult<IReadOnlyList<RecurringJobDefinition>>(
                _recurring.Values.Where(r => r.NextRunAt is null || r.NextRunAt <= now).Select(Copy).ToList());
    }

    /// <inheritdoc />
    public Task UpdateRecurringJobRunAsync(string recurringJobId, DateTimeOffset lastRun, DateTimeOffset nextRun, CancellationToken ct = default)
    {
        lock (_lock)
        {
            if (_recurring.TryGetValue(recurringJobId, out var def))
            {
                def.LastRunAt = lastRun;
                def.NextRunAt = nextRun;
            }
        }
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<bool> TryClaimRecurringRunAsync(string recurringJobId, DateTimeOffset now, DateTimeOffset nextRun,
        JobRecord job, CancellationToken ct = default)
    {
        lock (_lock)
        {
            if (!_recurring.TryGetValue(recurringJobId, out var def)
                || (def.NextRunAt is not null && def.NextRunAt > now))
                return Task.FromResult(false);

            // Insert first: if it fails, the definition is untouched and the run stays due.
            if (!_jobs.TryAdd(job.Id, Copy(job)))
                throw new InvalidOperationException($"A job with id '{job.Id}' already exists.");

            def.LastRunAt = now;
            def.NextRunAt = nextRun;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task<JobStorageStats> GetStatsAsync(CancellationToken ct = default)
    {
        lock (_lock)
        {
            var g = _jobs.Values.GroupBy(j => j.Status).ToDictionary(x => x.Key, x => x.Count());
            return Task.FromResult(new JobStorageStats(
                g.GetValueOrDefault(JobStatus.Scheduled),
                g.GetValueOrDefault(JobStatus.Processing),
                g.GetValueOrDefault(JobStatus.Succeeded),
                g.GetValueOrDefault(JobStatus.Failed),
                g.GetValueOrDefault(JobStatus.AwaitingRetry),
                g.GetValueOrDefault(JobStatus.DeadLetter)));
        }
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<JobRecord>> GetJobsAsync(JobStatus? status, int skip, int take, CancellationToken ct = default)
    {
        lock (_lock)
        {
            var query = _jobs.Values.AsEnumerable();
            if (status.HasValue) query = query.Where(j => j.Status == status);
            return Task.FromResult<IReadOnlyList<JobRecord>>(
                query.OrderByDescending(j => j.CreatedAt).Skip(skip).Take(take == 0 ? 50 : take).Select(Copy).ToList());
        }
    }

    // Due jobs are claimable once their time has come; processing jobs are claimable only after their lease expired.
    private static bool IsClaimable(JobRecord job, DateTimeOffset now) => job.Status switch
    {
        JobStatus.Scheduled or JobStatus.AwaitingRetry => job.ScheduledAt <= now,
        JobStatus.Processing => job.LeaseExpiresAt <= now,
        _ => false
    };

    // The fence: the stored job is still running under the exact claim the caller's record carries.
    private static bool HoldsLease(JobRecord stored, JobRecord caller) =>
        stored.Status == JobStatus.Processing
        && stored.ClaimedBy == caller.ClaimedBy
        && stored.LeaseToken == caller.LeaseToken;

    private static JobRecord Copy(JobRecord j) => new()
    {
        Id                 = j.Id,
        TypeName           = j.TypeName,
        MethodName         = j.MethodName,
        ParameterTypeNames = j.ParameterTypeNames,
        ArgumentsJson      = j.ArgumentsJson,
        Queue              = j.Queue,
        Priority           = j.Priority,
        Status             = j.Status,
        CreatedAt          = j.CreatedAt,
        ScheduledAt        = j.ScheduledAt,
        StartedAt          = j.StartedAt,
        CompletedAt        = j.CompletedAt,
        RetryCount         = j.RetryCount,
        MaxRetries         = j.MaxRetries,
        LastError          = j.LastError,
        RecurringJobId     = j.RecurringJobId,
        IdempotencyKey     = j.IdempotencyKey,
        ClaimedBy          = j.ClaimedBy,
        LeaseExpiresAt     = j.LeaseExpiresAt,
        LeaseToken         = j.LeaseToken
    };

    private static RecurringJobDefinition Copy(RecurringJobDefinition d) => new()
    {
        Id                 = d.Id,
        TypeName           = d.TypeName,
        MethodName         = d.MethodName,
        ParameterTypeNames = d.ParameterTypeNames,
        ArgumentsJson      = d.ArgumentsJson,
        CronExpression     = d.CronExpression,
        TimeZoneId         = d.TimeZoneId,
        Queue              = d.Queue,
        NextRunAt          = d.NextRunAt,
        LastRunAt          = d.LastRunAt
    };
}

/// <summary>Registers the in-memory storage provider.</summary>
public static class InMemoryStorageExtensions
{
    /// <summary>Registers <see cref="InMemoryJobStorage"/> as the job store.</summary>
    public static BackgroundJobsBuilder UseInMemoryStorage(this BackgroundJobsBuilder builder)
    {
        builder.Services.AddSingleton<IJobStorage, InMemoryJobStorage>();
        return builder;
    }
}
