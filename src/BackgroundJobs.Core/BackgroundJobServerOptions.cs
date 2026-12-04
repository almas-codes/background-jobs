namespace BackgroundJobs.Core;

/// <summary>Settings for the background worker. Bind or set them in <c>jobs.Configure(...)</c>.</summary>
public sealed class BackgroundJobServerOptions
{
    /// <summary>Queues this server claims jobs from.</summary>
    public string[] Queues { get; set; } = ["default"];

    /// <summary>Maximum number of jobs running at once on this server.</summary>
    public int WorkerCount { get; set; } = Environment.ProcessorCount * 2;

    /// <summary>Per-queue maximum concurrency. Queues not listed use <see cref="WorkerCount"/>.</summary>
    public Dictionary<string, int> QueueConcurrencyLimits { get; set; } = new();

    /// <summary>How often the worker polls storage for due jobs.</summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Maximum number of jobs claimed per poll.</summary>
    public int BatchSize { get; set; } = 50;

    /// <summary>
    /// How long a claim lasts without renewal. A running job renews its lease every third of this
    /// duration; if the server dies, the lease expires and another worker re-claims the job.
    /// </summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Unique identifier for this server instance — used for lease ownership.</summary>
    public string ServerId { get; set; } = CreateDefaultServerId();

    // "<machine>:<pid>:<12 hex chars>" — the random part is kept whole and the machine name is cut
    // first, so the id stays unique and at most 48 characters long.
    private static string CreateDefaultServerId()
    {
        var machine = Environment.MachineName;
        if (machine.Length > 24) machine = machine[..24];
        var random = Guid.NewGuid().ToString("N")[..12];
        return $"{machine}:{Environment.ProcessId}:{random}";
    }
}
