namespace BackgroundJobs.Sample.WebApi.Jobs;

/// <summary>
/// Always fails — demonstrates the retry engine and dead-letter flow.
/// Watch it in the /jobs dashboard.
/// </summary>
public sealed partial class FailingJob(ILogger<FailingJob> logger)
{
    /// <summary>Logs a warning and then throws, so the engine retries it.</summary>
    public Task ExecuteAsync(CancellationToken cancellationToken)
    {
        LogAboutToFail(logger);
        throw new InvalidOperationException("Simulated failure to demonstrate exponential backoff retries.");
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "This job always fails — watch it retry 3x then dead-letter in the dashboard!")]
    private static partial void LogAboutToFail(ILogger logger);
}
