using System.Collections.Concurrent;

namespace BackgroundJobs.Core;

/// <summary>
/// Bridges IJobClient.Cancel() with a currently-running job's CancellationTokenSource.
/// Shared singleton so the client and the engine can communicate without coupling.
/// </summary>
public sealed class JobCancellationRegistry
{
    private readonly ConcurrentDictionary<string, CancellationTokenSource> _running = new();

    /// <summary>Remembers the token source of a job that is now running.</summary>
    public void Register(string jobId, CancellationTokenSource cts) => _running[jobId] = cts;

    /// <summary>Forgets a job once it has finished.</summary>
    public void Unregister(string jobId) => _running.TryRemove(jobId, out _);

    /// <summary>Cancels a running job. Returns <c>false</c> when the job is not running on this server.</summary>
    public bool TryCancel(string jobId)
    {
        if (_running.TryGetValue(jobId, out var cts))
        {
            cts.Cancel();
            return true;
        }
        return false;
    }
}
