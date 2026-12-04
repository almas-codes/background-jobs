using BackgroundJobs.Abstractions;
using FluentAssertions;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>
/// Lease rules every <see cref="IJobStorage"/> must satisfy. Concrete classes supply the store
/// (in-memory, PostgreSQL) and inherit these tests unchanged.
/// </summary>
public abstract class StoreContract
{
    /// <summary>The store under test. Each test instance gets a fresh store.</summary>
    protected abstract IJobStorage? Store { get; }

    private static readonly TimeSpan ShortLease = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan LongLease  = TimeSpan.FromMinutes(5);

    /// <summary>A job whose worker died (lease expired) is claimed by a second worker.</summary>
    [Fact]
    public async Task ExpiredLeaseIsReclaimedByAnotherWorker()
    {
        var storage = Store;
        if (storage is null) return;
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var firstClaim = await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease);
        firstClaim.Should().ContainSingle(j => j.Id == id);

        await Task.Delay(300); // worker-a "crashes" and its lease runs out

        var reclaimed = await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease);

        reclaimed.Should().ContainSingle(j => j.Id == id);
        reclaimed[0].ClaimedBy.Should().Be("worker-b");
        reclaimed[0].Status.Should().Be(JobStatus.Processing);
    }

    /// <summary>While a lease is still live, no other worker may claim the job.</summary>
    [Fact]
    public async Task LiveLeaseIsNotReclaimed()
    {
        var storage = Store;
        if (storage is null) return;
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", LongLease);

        var second = await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease);

        second.Should().BeEmpty();
    }

    /// <summary>A heartbeat that renews the lease keeps the job out of reach after the original expiry time.</summary>
    [Fact]
    public async Task RenewedLeaseIsNotReclaimedAfterOriginalExpiry()
    {
        var storage = Store;
        if (storage is null) return;
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease);

        var renewed = await storage.RenewLeaseAsync(id, "worker-a", LongLease);
        await Task.Delay(300); // past the original 100 ms lease

        var second = await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease);

        renewed.Should().BeTrue();
        second.Should().BeEmpty("a renewed lease must not expire at the original time");
    }

    /// <summary>Only the worker that holds the lease can renew it; after a re-claim the old worker is refused.</summary>
    [Fact]
    public async Task OnlyCurrentOwnerCanRenewLease()
    {
        var storage = Store;
        if (storage is null) return;
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease);
        await Task.Delay(300);
        await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease);

        (await storage.RenewLeaseAsync(id, "worker-a", LongLease)).Should().BeFalse("worker-a lost its lease");
        (await storage.RenewLeaseAsync(id, "worker-b", LongLease)).Should().BeTrue("worker-b owns the job now");
    }

    /// <summary>Finished jobs are never re-claimed, even if an old lease timestamp is still in the past.</summary>
    [Fact]
    public async Task SucceededJobIsNeverReclaimed()
    {
        var storage = Store;
        if (storage is null) return;
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var claimed = await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease);
        claimed[0].Status = JobStatus.Succeeded;
        await storage.UpdateAsync(claimed[0]);

        await Task.Delay(300);
        var second = await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease);

        second.Should().NotContain(j => j.Id == id);
    }

    /// <summary>Four workers claiming at the same time never receive the same job.</summary>
    [Fact]
    public async Task ConcurrentClaimsNeverReturnTheSameJob()
    {
        var storage = Store;
        if (storage is null) return;
        var queue = $"q-{Guid.NewGuid():N}";
        for (var i = 0; i < 20; i++)
            await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1), queue));

        var batches = await Task.WhenAll(Enumerable.Range(0, 4).Select(w =>
            storage.ClaimDueJobsAsync([queue], 10, $"worker-{w}", LongLease)));

        var ids = batches.SelectMany(b => b).Select(j => j.Id).ToList();
        ids.Should().HaveCount(20);
        ids.Should().OnlyHaveUniqueItems("two workers must never hold the same job");
    }

    /// <summary>Enqueuing again with the same idempotency key returns the first job's id.</summary>
    [Fact]
    public async Task IdempotencyKeyReturnsExistingJobId()
    {
        var storage = Store;
        if (storage is null) return;
        var key = $"key-{Guid.NewGuid():N}";
        var first = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: key));

        var second = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: key));

        second.Should().Be(first);
    }

    /// <summary>Several servers see the same due recurring job; exactly one may claim the run.</summary>
    [Fact]
    public async Task ConcurrentRecurringClaimsHaveOneWinner()
    {
        var storage = Store;
        if (storage is null) return;
        await storage.UpsertRecurringJobAsync(new RecurringJobDefinition
        {
            Id                 = "nightly",
            TypeName           = typeof(object).AssemblyQualifiedName!,
            MethodName         = "ToString",
            ParameterTypeNames = [],
            ArgumentsJson      = "[]",
            CronExpression     = "0 2 * * *"
        });
        var now  = DateTimeOffset.UtcNow;
        var next = now.AddDays(1);

        var results = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ =>
            storage.TryClaimRecurringRunAsync("nightly", now, next)));

        results.Count(won => won).Should().Be(1);
    }
}
