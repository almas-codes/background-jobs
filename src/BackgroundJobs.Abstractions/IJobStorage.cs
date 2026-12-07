namespace BackgroundJobs.Abstractions;

/// <summary>
/// The only contract a persistence provider needs to implement.
/// All claim operations MUST be atomic and guarantee no two workers hold a live lease on the same job.
/// Every claim issues a new <see cref="JobRecord.LeaseToken"/>, and writes made under a claim are fenced on it,
/// so a worker that lost its lease cannot overwrite the result of the worker that re-claimed the job.
/// </summary>
public interface IJobStorage
{
    /// <summary>
    /// Persists a new job. Returns the existing job id when the idempotency key was already used by any
    /// job still stored, whatever its status (dead-lettered included).
    /// </summary>
    Task<string> CreateAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>Returns the job with the given id, or <c>null</c> when it does not exist.</summary>
    Task<JobRecord?> GetAsync(string jobId, CancellationToken ct = default);

    /// <summary>
    /// Atomically claims up to <paramref name="batchSize"/> jobs that are runnable: either due
    /// (<c>Scheduled</c>/<c>AwaitingRetry</c> with <c>ScheduledAt</c> in the past) or orphaned
    /// (<c>Processing</c> with an expired lease). Claimed jobs are marked <c>Processing</c>
    /// and leased to <paramref name="serverId"/> for <paramref name="leaseDuration"/> under a new lease token.
    /// Re-claiming an orphan counts as an attempt (<c>RetryCount</c> + 1); once that passes <c>MaxRetries</c>
    /// the job is dead-lettered in the same step and not returned.
    /// PostgreSQL: use FOR UPDATE SKIP LOCKED. SQL Server: use READPAST+ROWLOCK. Redis: Lua script.
    /// </summary>
    Task<IReadOnlyList<JobRecord>> ClaimDueJobsAsync(
        string[] queues, int batchSize, string serverId,
        TimeSpan leaseDuration, CancellationToken ct = default);

    /// <summary>
    /// Extends the lease of a claimed job. Succeeds only while the job is still <c>Processing</c> under the
    /// claim the record carries (<see cref="JobRecord.ClaimedBy"/> and <see cref="JobRecord.LeaseToken"/>).
    /// Returns <c>false</c> when the lease was lost because another worker re-claimed the job.
    /// </summary>
    Task<bool> RenewLeaseAsync(JobRecord job, TimeSpan leaseDuration, CancellationToken ct = default);

    /// <summary>
    /// Writes the job's status fields back to storage. When the record carries a lease token the write is
    /// fenced: it applies only while the job is still <c>Processing</c> under that claim. A record without a
    /// token (an admin write such as requeue) is written unconditionally. Returns <c>true</c> when the write won.
    /// </summary>
    Task<bool> UpdateAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>Deletes a job. Returns <c>true</c> when a job was removed.</summary>
    Task<bool> DeleteAsync(string jobId, CancellationToken ct = default);

    /// <summary>Marks a job as permanently failed (<c>DeadLetter</c>). Fenced like <see cref="UpdateAsync"/>; returns <c>true</c> when the write won.</summary>
    Task<bool> MoveToDeadLetterAsync(JobRecord job, CancellationToken ct = default);

    /// <summary>
    /// Inserts or updates a recurring job definition. An update keeps the stored next run unless the schedule
    /// (cron expression or time zone) changed, so re-registering at startup never skips a due run.
    /// </summary>
    Task UpsertRecurringJobAsync(RecurringJobDefinition definition, CancellationToken ct = default);

    /// <summary>Removes a recurring job definition.</summary>
    Task RemoveRecurringJobAsync(string recurringJobId, CancellationToken ct = default);

    /// <summary>Returns recurring definitions whose next run is null or at/before <paramref name="now"/>.</summary>
    Task<IReadOnlyList<RecurringJobDefinition>> GetDueRecurringJobsAsync(DateTimeOffset now, CancellationToken ct = default);

    /// <summary>Records that a recurring job ran and when it runs next.</summary>
    Task UpdateRecurringJobRunAsync(string recurringJobId, DateTimeOffset lastRun, DateTimeOffset nextRun, CancellationToken ct = default);

    /// <summary>
    /// Atomically claims one run of a recurring job and creates its <paramref name="job"/>. Succeeds only if the
    /// definition is still due at <paramref name="now"/> (next run null or at/before now); it then records
    /// <paramref name="now"/> as the last run and <paramref name="nextRun"/> as the next. The claim and the insert
    /// are one step, so if the job cannot be created the run is not used up.
    /// Exactly one of several concurrent callers gets <c>true</c>.
    /// </summary>
    Task<bool> TryClaimRecurringRunAsync(string recurringJobId, DateTimeOffset now, DateTimeOffset nextRun, JobRecord job, CancellationToken ct = default);

    /// <summary>Returns job counts grouped by status.</summary>
    Task<JobStorageStats> GetStatsAsync(CancellationToken ct = default);

    /// <summary>Returns a page of jobs, newest first, optionally filtered by status.</summary>
    Task<IReadOnlyList<JobRecord>> GetJobsAsync(JobStatus? status, int skip, int take, CancellationToken ct = default);
}
