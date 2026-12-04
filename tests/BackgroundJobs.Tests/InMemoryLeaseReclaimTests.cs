using BackgroundJobs.Abstractions;
using BackgroundJobs.Storage.InMemory;

namespace BackgroundJobs.Tests;

/// <summary>Runs the shared lease contract against the in-memory store.</summary>
public sealed class InMemoryLeaseReclaimTests : LeaseReclaimContract
{
    /// <inheritdoc />
    protected override IJobStorage? Store { get; } = new InMemoryJobStorage();
}
