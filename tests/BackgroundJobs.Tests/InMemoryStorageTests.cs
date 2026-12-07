using BackgroundJobs.Abstractions;
using BackgroundJobs.Core;
using BackgroundJobs.Storage.InMemory;
using FluentAssertions;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>Behaviour of the in-memory store and core helpers that do not need a database.</summary>
public class InMemoryStorageTests
{
    [Fact]
    public async Task ClaimDueJobsReturnsOnlyDueJobs()
    {
        var storage = new InMemoryJobStorage();
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddMinutes(10), "default")); // future — must NOT be claimed
        var dueId = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1), "default"));

        var claimed = await storage.ClaimDueJobsAsync(["default"], 10, "server-1", TimeSpan.FromMinutes(5));

        claimed.Should().HaveCount(1);
        claimed[0].Id.Should().Be(dueId);
        claimed[0].Status.Should().Be(JobStatus.Processing);
    }

    /// <summary>
    /// A worker changes its claimed record field by field before saving. The store hands out copies,
    /// so another poller never sees the half-updated job and cannot run it again early.
    /// </summary>
    [Fact]
    public async Task UnsavedChangesToAClaimedJobAreInvisibleToOtherPollers()
    {
        var storage = new InMemoryJobStorage();
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var claimed = (await storage.ClaimDueJobsAsync(["default"], 10, "server-1", TimeSpan.FromMinutes(5)))[0];

        claimed.Status = JobStatus.AwaitingRetry; // ScheduledAt (the backoff) not set yet
        var second = await storage.ClaimDueJobsAsync(["default"], 10, "server-2", TimeSpan.FromMinutes(5));

        second.Should().BeEmpty();
        (await storage.GetAsync(id))!.Status.Should().Be(JobStatus.Processing);
    }

    [Fact]
    public async Task ClaimDueJobsNeverReturnsSameJobTwice()
    {
        var storage = new InMemoryJobStorage();
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1), "default"));

        var first  = await storage.ClaimDueJobsAsync(["default"], 10, "server-1", TimeSpan.FromMinutes(5));
        var second = await storage.ClaimDueJobsAsync(["default"], 10, "server-2", TimeSpan.FromMinutes(5));

        first.Should().HaveCount(1);
        second.Should().BeEmpty("same job must never be claimed by two workers");
    }

    [Fact]
    public async Task IdempotencyKeyDeduplicatesEnqueue()
    {
        var storage = new InMemoryJobStorage();
        var id1 = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: "key-abc"));
        var id2 = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: "key-abc"));

        id1.Should().Be(id2, "same idempotency key must return the existing job id");
        (await storage.GetStatsAsync()).Scheduled.Should().Be(1);
    }

    [Fact]
    public async Task MoveToDeadLetterSetsCorrectStatus()
    {
        var storage = new InMemoryJobStorage();
        var id  = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow));
        var job = (await storage.GetAsync(id))!;

        await storage.MoveToDeadLetterAsync(job);

        (await storage.GetAsync(id))!.Status.Should().Be(JobStatus.DeadLetter);
    }

    [Fact]
    public async Task StatsReflectAccurateCountsAfterTransitions()
    {
        var storage = new InMemoryJobStorage();
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow));
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow));

        var claimed = await storage.ClaimDueJobsAsync(["default"], 1, "server", TimeSpan.FromMinutes(1));
        claimed[0].Status = JobStatus.Succeeded;
        await storage.UpdateAsync(claimed[0]);

        var stats = await storage.GetStatsAsync();
        stats.Scheduled.Should().Be(1);
        stats.Succeeded.Should().Be(1);
    }

    [Fact]
    public void RetryBackoffGrowsExponentiallyAndStaysWithinCap()
    {
        var d1  = RetryBackoffCalculator.GetDelay(1);
        var d3  = RetryBackoffCalculator.GetDelay(3);
        var d20 = RetryBackoffCalculator.GetDelay(20);

        d3.Should().BeGreaterThan(d1);
        d20.TotalMinutes.Should().BeLessThanOrEqualTo(14,
            "delay must never exceed 10min cap + 30% jitter");
    }

    [Fact]
    public async Task PriorityHighJobsAreClaimedBeforeLowPriority()
    {
        var storage = new InMemoryJobStorage();
        var queue = "default";
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-2), queue, priority: JobPriority.Low));
        var highId = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1), queue, priority: JobPriority.Critical));

        var claimed = await storage.ClaimDueJobsAsync([queue], 1, "server", TimeSpan.FromMinutes(1));

        claimed.Should().HaveCount(1);
        claimed[0].Id.Should().Be(highId, "Critical priority job must be dispatched first");
    }
}
