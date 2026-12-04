namespace BackgroundJobs.Abstractions;

/// <summary>
/// The only contract a persistence provider needs to implement.
/// All claim operations MUST be atomic and guarantee no two workers hold a live lease on the same job.
/// </summary>
public interface IJobStorage
{
    /// <summary>Persists a new job. Returns the existing job id when the idempotency key was already used.</summary>
    Task<string> CreateAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>Returns the job with the given id, or <c>null</c> when it does not exist.</summary>
    Task<JobRecord?> GetAsync(string jobId, CancellationToken ct = default);

    /// <summary>
    /// Atomically claims up to <paramref name="batchSize"/> jobs that are runnable: either due
    /// (<c>Scheduled</c>/<c>AwaitingRetry</c> with <c>ScheduledAt</c> in the past) or orphaned
    /// (<c>Processing</c> with an expired lease). Claimed jobs are marked <c>Processing</c>
    /// and leased to <paramref name="serverId"/> for <paramref name="leaseDuration"/>.
    /// PostgreSQL: use FOR UPDATE SKIP LOCKED. SQL Server: use READPAST+ROWLOCK. Redis: Lua script.
    /// </summary>
    Task<IReadOnlyList<JobRecord>> ClaimDueJobsAsync(
        string[] queues, int batchSize, string serverId,
        TimeSpan leaseDuration, CancellationToken ct = default);

    /// <summary>
    /// Extends the lease of a job this server still owns. Returns <c>false</c> when the job is no
    /// longer leased to <paramref name="serverId"/> (its lease expired and another worker re-claimed it).
    /// </summary>
    Task<bool> RenewLeaseAsync(string jobId, string serverId, TimeSpan leaseDuration, CancellationToken ct = default);

    /// <summary>Writes the job's current state back to storage.</summary>
    Task UpdateAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>Deletes a job. Returns <c>true</c> when a job was removed.</summary>
    Task<bool> DeleteAsync(string jobId, CancellationToken ct = default);

    /// <summary>Marks a job as permanently failed (<c>DeadLetter</c>).</summary>
    Task MoveToDeadLetterAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>Inserts or updates a recurring job definition.</summary>
    Task UpsertRecurringJobAsync(RecurringJobDefinition definition, CancellationToken ct = default);

    /// <summary>Removes a recurring job definition.</summary>
    Task RemoveRecurringJobAsync(string recurringJobId, CancellationToken ct = default);

    /// <summary>Returns recurring definitions whose next run is null or at/before <paramref name="now"/>.</summary>
    Task<IReadOnlyList<RecurringJobDefinition>> GetDueRecurringJobsAsync(DateTimeOffset now, CancellationToken ct = default);

    /// <summary>Records that a recurring job ran and when it runs next.</summary>
    Task UpdateRecurringJobRunAsync(string recurringJobId, DateTimeOffset lastRun, DateTimeOffset nextRun, CancellationToken ct = default);

    /// <summary>
    /// Atomically claims one run of a recurring job: succeeds only if it is still due at <paramref name="now"/>
    /// (next run null or at/before now), and then records <paramref name="now"/> as the last run and
    /// <paramref name="nextRun"/> as the next. Exactly one of several concurrent callers gets <c>true</c>.
    /// </summary>
    Task<bool> TryClaimRecurringRunAsync(string recurringJobId, DateTimeOffset now, DateTimeOffset nextRun, CancellationToken ct = default);

    /// <summary>Returns job counts grouped by status.</summary>
    Task<JobStorageStats> GetStatsAsync(CancellationToken ct = default);

    /// <summary>Returns a page of jobs, newest first, optionally filtered by status.</summary>
    Task<IReadOnlyList<JobRecord>> GetJobsAsync(JobStatus? status, int skip, int take, CancellationToken ct = default);
}
