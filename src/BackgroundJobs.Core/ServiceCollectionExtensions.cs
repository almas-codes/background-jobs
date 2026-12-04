using BackgroundJobs.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace BackgroundJobs.Core;

/// <summary>Fluent builder passed to <c>AddBackgroundJobs</c> so storage providers can register themselves.</summary>
public sealed class BackgroundJobsBuilder(IServiceCollection services)
{
    /// <summary>The application's service collection.</summary>
    public IServiceCollection Services { get; } = services;

    /// <summary>Sets the worker options (queues, worker count, polling interval, lease duration).</summary>
    public BackgroundJobsBuilder Configure(Action<BackgroundJobServerOptions> configure)
    {
        Services.Configure(configure);
        return this;
    }
}

/// <summary>Extension methods that register the job engine.</summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the BackgroundJobs engine. Call a storage extension (UseInMemoryStorage,
    /// UsePostgreSql, etc.) inside the <paramref name="configure"/> callback.
    /// </summary>
    public static IServiceCollection AddBackgroundJobs(
        this IServiceCollection services, Action<BackgroundJobsBuilder>? configure = null)
    {
        services.AddOptions<BackgroundJobServerOptions>();
        services.TryAddSingleton<JobActivator>();
        services.TryAddSingleton<JobCancellationRegistry>();
        services.TryAddSingleton<IJobClient, BackgroundJobClient>();
        services.TryAddSingleton<IRecurringJobManager, RecurringJobManager>();
        services.AddHostedService<BackgroundJobServerHostedService>();

        configure?.Invoke(new BackgroundJobsBuilder(services));

        // Guard: blow up early if no storage provider was registered.
        services.TryAddSingleton<IJobStorage>(_ =>
            throw new InvalidOperationException(
                "No job storage configured. Call .UseInMemoryStorage() or .UsePostgreSql() " +
                "inside AddBackgroundJobs(builder => ...)."));

        return services;
    }
}
