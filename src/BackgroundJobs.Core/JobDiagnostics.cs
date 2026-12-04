using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace BackgroundJobs.Core;

/// <summary>
/// OpenTelemetry integration — plug ActivitySource + Meter into your OTEL pipeline
/// and get traces and metrics for free.
/// </summary>
public static class JobDiagnostics
{
    /// <summary>Name of the <see cref="ActivitySource"/> and <see cref="Meter"/>; pass it to OpenTelemetry.</summary>
    public const string SourceName = "BackgroundJobs";

    /// <summary>Emits one <c>job.execute</c> span per job run.</summary>
    public static readonly ActivitySource ActivitySource = new(SourceName);

    private static readonly Meter Meter = new(SourceName);

    /// <summary>Count of jobs enqueued (tagged by queue).</summary>
    public static readonly Counter<long> JobsEnqueued = Meter.CreateCounter<long>("background_jobs.enqueued");

    /// <summary>Count of jobs that completed successfully.</summary>
    public static readonly Counter<long> JobsSucceeded = Meter.CreateCounter<long>("background_jobs.succeeded");

    /// <summary>Count of failed attempts.</summary>
    public static readonly Counter<long> JobsFailed = Meter.CreateCounter<long>("background_jobs.failed");

    /// <summary>Count of jobs moved to the dead-letter state.</summary>
    public static readonly Counter<long> JobsDeadLettered = Meter.CreateCounter<long>("background_jobs.dead_lettered");

    /// <summary>Duration of each job attempt, in milliseconds.</summary>
    public static readonly Histogram<double> JobDuration = Meter.CreateHistogram<double>("background_jobs.duration_ms");
}
