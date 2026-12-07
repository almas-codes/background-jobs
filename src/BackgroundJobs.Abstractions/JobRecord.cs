namespace BackgroundJobs.Abstractions;

/// <summary>One enqueued unit of work: what to call, its arguments, and its lifecycle state.</summary>
public sealed class JobRecord
{
    /// <summary>Unique job id.</summary>
    public string Id { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>Assembly-qualified name of the job class.</summary>
    public required string TypeName { get; init; }

    /// <summary>Name of the method to invoke.</summary>
    public required string MethodName { get; init; }

    /// <summary>Assembly-qualified parameter type names, used to pick the right overload.</summary>
    public required string[] ParameterTypeNames { get; init; }

    /// <summary>Method arguments serialized as a JSON array.</summary>
    public required string ArgumentsJson { get; init; }

    /// <summary>Queue the job belongs to.</summary>
    public string Queue { get; init; } = "default";

    /// <summary>Dispatch priority within a queue.</summary>
    public JobPriority Priority { get; init; } = JobPriority.Normal;

    /// <summary>Current lifecycle state.</summary>
    public JobStatus Status { get; set; } = JobStatus.Scheduled;

    /// <summary>When the job was enqueued.</summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Earliest time the job may be claimed.</summary>
    public DateTimeOffset ScheduledAt { get; set; } = DateTimeOffset.UtcNow;

    /// <summary>When the current attempt started.</summary>
    public DateTimeOffset? StartedAt { get; set; }

    /// <summary>When the job finished (succeeded, cancelled or dead-lettered).</summary>
    public DateTimeOffset? CompletedAt { get; set; }

    /// <summary>Number of failed attempts so far.</summary>
    public int RetryCount { get; set; }

    /// <summary>Failed attempts allowed before the job is dead-lettered.</summary>
    public int MaxRetries { get; init; } = 3;

    /// <summary>Exception text from the most recent failed attempt.</summary>
    public string? LastError { get; set; }

    /// <summary>Id of the recurring definition that created this job, if any.</summary>
    public string? RecurringJobId { get; init; }

    /// <summary>Optional key that makes enqueueing idempotent.</summary>
    public string? IdempotencyKey { get; init; }

    /// <summary>Id of the server that currently holds the lease.</summary>
    public string? ClaimedBy { get; set; }

    /// <summary>When the current lease ends. After this time another worker may re-claim the job.</summary>
    public DateTimeOffset? LeaseExpiresAt { get; set; }

    /// <summary>
    /// Fencing token of the current claim, new on every claim. A write that carries an old token is refused,
    /// so a worker that lost its lease cannot overwrite the job. <c>null</c> marks an unfenced (admin) write.
    /// </summary>
    public Guid? LeaseToken { get; set; }
}

/// <summary>Serialized form of a call expression: type, method, parameter types and JSON arguments.</summary>
public sealed record JobInvocationData(
    string TypeName,
    string MethodName,
    string[] ParameterTypeNames,
    string ArgumentsJson);

/// <summary>A cron-scheduled job definition. The engine turns it into a <see cref="JobRecord"/> each time it is due.</summary>
public sealed class RecurringJobDefinition
{
    /// <summary>Stable name of the recurring job; re-registering the same id updates it.</summary>
    public required string Id { get; init; }

    /// <summary>Assembly-qualified name of the job class.</summary>
    public required string TypeName { get; init; }

    /// <summary>Name of the method to invoke.</summary>
    public required string MethodName { get; init; }

    /// <summary>Assembly-qualified parameter type names.</summary>
    public required string[] ParameterTypeNames { get; init; }

    /// <summary>Method arguments serialized as a JSON array.</summary>
    public required string ArgumentsJson { get; init; }

    /// <summary>Standard five-field cron expression.</summary>
    public required string CronExpression { get; init; }

    /// <summary>IANA or Windows time zone id the cron expression is evaluated in.</summary>
    public string TimeZoneId { get; init; } = "UTC";

    /// <summary>Queue that created jobs are placed in.</summary>
    public string Queue { get; init; } = "default";

    /// <summary>Next scheduled run, or <c>null</c> when the definition has never run.</summary>
    public DateTimeOffset? NextRunAt { get; set; }

    /// <summary>Last time a job was created from this definition.</summary>
    public DateTimeOffset? LastRunAt { get; set; }
}

/// <summary>Job counts per status, as returned by <see cref="IJobStorage.GetStatsAsync"/>.</summary>
public sealed record JobStorageStats(
    int Scheduled, int Processing, int Succeeded,
    int Failed, int AwaitingRetry, int DeadLetter);
