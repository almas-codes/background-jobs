using BackgroundJobs.Abstractions;

namespace BackgroundJobs.Tests;

/// <summary>Builds <see cref="JobRecord"/>s for tests.</summary>
internal static class TestJobs
{
    /// <summary>Creates a job due at <paramref name="scheduledAt"/> in the "default" queue unless another queue is given.</summary>
    public static JobRecord Make(DateTimeOffset scheduledAt, string queue = "default",
        string? idempotencyKey = null, JobPriority priority = JobPriority.Normal) => new()
    {
        TypeName           = typeof(object).AssemblyQualifiedName!,
        MethodName         = "ToString",
        ParameterTypeNames = [],
        ArgumentsJson      = "[]",
        Queue              = queue,
        ScheduledAt        = scheduledAt,
        IdempotencyKey     = idempotencyKey,
        Priority           = priority
    };
}
