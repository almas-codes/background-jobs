namespace BackgroundJobs.Sample.WebApi.Jobs;

/// <summary>Writes the daily report. Used as the target of a recurring cron job.</summary>
public sealed partial class DailyReportJob(ILogger<DailyReportJob> logger)
{
    /// <summary>Generates the daily report.</summary>
    public Task ExecuteAsync(CancellationToken cancellationToken)
    {
        LogGenerating(logger, DateTimeOffset.UtcNow);
        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Generating daily report at {Time}")]
    private static partial void LogGenerating(ILogger logger, DateTimeOffset time);
}
