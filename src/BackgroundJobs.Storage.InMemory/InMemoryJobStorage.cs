using System.Collections.Concurrent;
using BackgroundJobs.Abstractions;
using BackgroundJobs.Core;
using Microsoft.Extensions.DependencyInjection;

namespace BackgroundJobs.Storage.InMemory;

/// <summary>
/// Thread-safe in-memory storage. Perfect for development and testing.
/// For production use PostgreSQL or SQL Server.
/// </summary>
public sealed class InMemoryJobStorage : IJobStorage
{
    private readonly ConcurrentDictionary<string, JobRecord> _jobs = new();
    private readonly ConcurrentDictionary<string, RecurringJobDefinition> _recurring = new();
    private readonly object _claimLock = new();

    /// <inheritdoc />
    public Task<string> CreateAsync(JobRecord job, CancellationToken ct = default)
    {
        if (job.IdempotencyKey is not null)
        {
            var existing = _jobs.Values.FirstOrDefault(
                j => j.IdempotencyKey == job.IdempotencyKey && j.Status != JobStatus.DeadLetter);
            if (existing is not null)
                return Task.FromResult(existing.Id);
        }
        _jobs[job.Id] = job;
        return Task.FromResult(job.Id);
    }

    /// <inheritdoc />
    public Task<JobRecord?> GetAsync(string jobId, CancellationToken ct = default)
        => Task.FromResult(_jobs.GetValueOrDefault(jobId));

    /// <inheritdoc />
    public Task<IReadOnlyList<JobRecord>> ClaimDueJobsAsync(
        string[] queues, int batchSize, string serverId, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        // Lock ensures no two concurrent pollers claim the same job (mirrors SKIP LOCKED semantics)
        var now = DateTimeOffset.UtcNow;
        lock (_claimLock)
        {
            var due = _jobs.Values
                .Where(j => queues.Contains(j.Queue) && IsClaimable(j, now))
                .OrderByDescending(j => j.Priority)
                .ThenBy(j => j.ScheduledAt)
                .Take(batchSize)
                .ToList();

            foreach (var job in due)
            {
                job.Status         = JobStatus.Processing;
                job.ClaimedBy      = serverId;
                job.LeaseExpiresAt = now + leaseDuration;
            }

            return Task.FromResult<IReadOnlyList<JobRecord>>(due);
        }
    }

    /// <inheritdoc />
    public Task<bool> RenewLeaseAsync(string jobId, string serverId, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        lock (_claimLock)
        {
            if (!_jobs.TryGetValue(jobId, out var job)
                || job.Status != JobStatus.Processing
                || job.ClaimedBy != serverId)
                return Task.FromResult(false);

            job.LeaseExpiresAt = DateTimeOffset.UtcNow + leaseDuration;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task UpdateAsync(JobRecord job, CancellationToken ct = default)
    {
        _jobs[job.Id] = job;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<bool> DeleteAsync(string jobId, CancellationToken ct = default)
        => Task.FromResult(_jobs.TryRemove(jobId, out _));

    /// <inheritdoc />
    public Task MoveToDeadLetterAsync(JobRecord job, CancellationToken ct = default)
    {
        job.Status = JobStatus.DeadLetter;
        _jobs[job.Id] = job;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task UpsertRecurringJobAsync(RecurringJobDefinition definition, CancellationToken ct = default)
    {
        _recurring[definition.Id] = definition;
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task RemoveRecurringJobAsync(string recurringJobId, CancellationToken ct = default)
    {
        _recurring.TryRemove(recurringJobId, out _);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<RecurringJobDefinition>> GetDueRecurringJobsAsync(DateTimeOffset now, CancellationToken ct = default)
        => Task.FromResult<IReadOnlyList<RecurringJobDefinition>>(
            _recurring.Values.Where(r => r.NextRunAt is null || r.NextRunAt <= now).ToList());

    /// <inheritdoc />
    public Task UpdateRecurringJobRunAsync(string recurringJobId, DateTimeOffset lastRun, DateTimeOffset nextRun, CancellationToken ct = default)
    {
        if (_recurring.TryGetValue(recurringJobId, out var def))
        {
            def.LastRunAt = lastRun;
            def.NextRunAt = nextRun;
        }
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<bool> TryClaimRecurringRunAsync(string recurringJobId, DateTimeOffset now, DateTimeOffset nextRun, CancellationToken ct = default)
    {
        lock (_claimLock)
        {
            if (!_recurring.TryGetValue(recurringJobId, out var def)
                || (def.NextRunAt is not null && def.NextRunAt > now))
                return Task.FromResult(false);

            def.LastRunAt = now;
            def.NextRunAt = nextRun;
            return Task.FromResult(true);
        }
    }

    /// <inheritdoc />
    public Task<JobStorageStats> GetStatsAsync(CancellationToken ct = default)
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

    /// <inheritdoc />
    public Task<IReadOnlyList<JobRecord>> GetJobsAsync(JobStatus? status, int skip, int take, CancellationToken ct = default)
    {
        var query = _jobs.Values.AsEnumerable();
        if (status.HasValue) query = query.Where(j => j.Status == status);
        return Task.FromResult<IReadOnlyList<JobRecord>>(
            query.OrderByDescending(j => j.CreatedAt).Skip(skip).Take(take == 0 ? 50 : take).ToList());
    }

    // Due jobs are claimable once their time has come; processing jobs are claimable only after their lease expired.
    private static bool IsClaimable(JobRecord job, DateTimeOffset now) => job.Status switch
    {
        JobStatus.Scheduled or JobStatus.AwaitingRetry => job.ScheduledAt <= now,
        JobStatus.Processing => job.LeaseExpiresAt <= now,
        _ => false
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
