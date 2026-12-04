namespace BackgroundJobs.Abstractions;

/// <summary>Lifecycle state of a job. Values are persisted, so do not renumber them.</summary>
public enum JobStatus
{
    /// <summary>Waiting to run for the first time.</summary>
    Scheduled    = 0,

    /// <summary>Claimed by a worker and running (or orphaned if its lease expires).</summary>
    Processing   = 1,

    /// <summary>Finished without error.</summary>
    Succeeded    = 2,

    /// <summary>Reserved; not assigned by the current engine.</summary>
    Failed       = 3,

    /// <summary>Failed once and waiting for its backoff delay before the next attempt.</summary>
    AwaitingRetry = 4,

    /// <summary>Cancelled by request.</summary>
    Deleted      = 5,

    /// <summary>Failed more than <see cref="JobRecord.MaxRetries"/> times.</summary>
    DeadLetter   = 6
}

/// <summary>Dispatch priority. Higher values are claimed first within a queue.</summary>
public enum JobPriority
{
    /// <summary>Lowest priority.</summary>
    Low      = 0,

    /// <summary>Default priority.</summary>
    Normal   = 1,

    /// <summary>Dispatched before normal jobs.</summary>
    High     = 2,

    /// <summary>Dispatched first.</summary>
    Critical = 3
}
