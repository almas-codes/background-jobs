namespace BackgroundJobs.Sample.WebApi.Jobs;

/// <summary>Sends a welcome email. Shows a job with an argument and a cancellable delay.</summary>
public sealed partial class EmailJob(ILogger<EmailJob> logger)
{
    /// <summary>Sends the welcome email for <paramref name="userId"/>.</summary>
    public async Task ExecuteAsync(string userId, CancellationToken cancellationToken)
    {
        LogSending(logger, userId);
        await Task.Delay(1500, cancellationToken);
        LogSent(logger, userId);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Sending welcome email to user {UserId}...")]
    private static partial void LogSending(ILogger logger, string userId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Email sent to user {UserId}")]
    private static partial void LogSent(ILogger logger, string userId);
}
