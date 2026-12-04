using System.Linq.Expressions;

namespace BackgroundJobs.Abstractions;

/// <summary>Enqueues, deletes, requeues and cancels jobs.</summary>
public interface IJobClient
{
    /// <summary>Enqueues a job synchronously. Returns the job id.</summary>
    /// <typeparam name="T">The job class.</typeparam>
    /// <param name="methodCall">The call to run, e.g. <c>x =&gt; x.ExecuteAsync(id, CancellationToken.None)</c>.</param>
    /// <param name="delay">Run no earlier than this long from now.</param>
    /// <param name="enqueueAt">Run no earlier than this instant.</param>
    /// <param name="priority">Dispatch priority within the queue.</param>
    /// <param name="queue">Queue to place the job in.</param>
    /// <param name="maxRetries">Failed attempts allowed before dead-lettering.</param>
    /// <param name="idempotencyKey">Returns the existing job id when the key was already used.</param>
    string Enqueue<T>(
        Expression<Func<T, Task>> methodCall,
        TimeSpan? delay = null,
        DateTimeOffset? enqueueAt = null,
        JobPriority priority = JobPriority.Normal,
        string queue = "default",
        int? maxRetries = null,
        string? idempotencyKey = null);

    /// <summary>Enqueues a job asynchronously. Returns the job id.</summary>
    /// <inheritdoc cref="Enqueue{T}"/>
    Task<string> EnqueueAsync<T>(
        Expression<Func<T, Task>> methodCall,
        TimeSpan? delay = null,
        DateTimeOffset? enqueueAt = null,
        JobPriority priority = JobPriority.Normal,
        string queue = "default",
        int? maxRetries = null,
        string? idempotencyKey = null,
        CancellationToken ct = default);

    /// <summary>Deletes a job. Returns <c>true</c> when it existed.</summary>
    bool Delete(string jobId);

    /// <summary>Puts a failed or dead-lettered job back in the queue. Returns <c>true</c> when it was requeued.</summary>
    bool Requeue(string jobId);

    /// <summary>Cooperatively cancels a running job — job must observe CancellationToken.</summary>
    bool Cancel(string jobId);
}

/// <summary>Registers and removes cron-scheduled jobs.</summary>
public interface IRecurringJobManager
{
    /// <summary>Registers a recurring job, or updates it if the id already exists.</summary>
    /// <typeparam name="T">The job class.</typeparam>
    /// <param name="recurringJobId">Stable name for the recurring job.</param>
    /// <param name="methodCall">The call to run on each occurrence.</param>
    /// <param name="cronExpression">Standard five-field cron expression.</param>
    /// <param name="timeZoneId">Time zone the cron expression is evaluated in.</param>
    /// <param name="queue">Queue to place each created job in.</param>
    void AddOrUpdate<T>(
        string recurringJobId,
        Expression<Func<T, Task>> methodCall,
        string cronExpression,
        string timeZoneId = "UTC",
        string queue = "default");

    /// <summary>Removes a recurring job if it is registered.</summary>
    void RemoveIfExists(string recurringJobId);
}
