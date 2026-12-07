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
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var claim = (await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease))[0];

        var renewed = await storage.RenewLeaseAsync(claim, LongLease);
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
        await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var claimA = (await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease))[0];
        await Task.Delay(300);
        var claimB = (await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease))[0];

        (await storage.RenewLeaseAsync(claimA, LongLease)).Should().BeFalse("worker-a lost its lease");
        (await storage.RenewLeaseAsync(claimB, LongLease)).Should().BeTrue("worker-b owns the job now");
    }

    /// <summary>
    /// Fencing: worker-a stalls past its lease, worker-b re-claims and finishes the job. worker-a's late
    /// writes are refused and do not overwrite worker-b's result.
    /// </summary>
    [Fact]
    public async Task WorkerThatLostItsLeaseCannotOverwriteTheJob()
    {
        var storage = Store;
        if (storage is null) return;
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1)));
        var claimA = (await storage.ClaimDueJobsAsync(["default"], 10, "worker-a", ShortLease))[0];
        await Task.Delay(300); // worker-a stalls; its lease runs out
        var claimB = (await storage.ClaimDueJobsAsync(["default"], 10, "worker-b", LongLease))[0];

        claimA.Status = JobStatus.AwaitingRetry;
        claimA.RetryCount = 5;
        claimA.LastError  = "stale";
        var staleWrite = await storage.UpdateAsync(claimA);
        claimB.Status = JobStatus.Succeeded;
        var ownerWrite = await storage.UpdateAsync(claimB);
        var staleDeadLetter = await storage.MoveToDeadLetterAsync(claimA);

        claimB.LeaseToken.Should().NotBe(claimA.LeaseToken!.Value, "every claim gets a new token");
        staleWrite.Should().BeFalse("worker-a no longer holds the lease");
        ownerWrite.Should().BeTrue();
        staleDeadLetter.Should().BeFalse();
        var stored = await storage.GetAsync(id);
        stored!.Status.Should().Be(JobStatus.Succeeded);
        stored.RetryCount.Should().Be(1, "worker-b's re-claim counts one attempt; worker-a's write is refused");
        stored.LastError.Should().BeNull();
    }

    /// <summary>
    /// Poison job: its worker dies every time, so its lease keeps expiring. Each re-claim counts as an attempt,
    /// and once that passes MaxRetries the job is dead-lettered instead of being handed out again.
    /// </summary>
    [Fact]
    public async Task JobThatNeverFinishesIsDeadLetteredAfterMaxReclaims()
    {
        var storage = Store;
        if (storage is null) return;
        var lease = TimeSpan.FromMilliseconds(50);
        var id = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddSeconds(-1), maxRetries: 2));

        var claims = new List<int>();
        for (var i = 0; i < 4; i++)
        {
            claims.Add((await storage.ClaimDueJobsAsync(["default"], 10, $"worker-{i}", lease)).Count);
            await Task.Delay(150); // the worker "crashes"; its lease runs out
        }

        claims.Should().Equal([1, 1, 1, 0], "the first claim plus two re-claims run; the third re-claim dead-letters");
        var stored = await storage.GetAsync(id);
        stored!.Status.Should().Be(JobStatus.DeadLetter);
        stored.RetryCount.Should().Be(3);
        stored.LastError.Should().Contain("Lease expired too many times");
    }

    /// <summary>An idempotency key stays taken after its job is dead-lettered (PostgreSQL's UNIQUE constraint; in-memory matches).</summary>
    [Fact]
    public async Task IdempotencyKeyStaysTakenAfterDeadLetter()
    {
        var storage = Store;
        if (storage is null) return;
        var key = $"key-{Guid.NewGuid():N}";
        var first = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: key));
        await storage.MoveToDeadLetterAsync((await storage.GetAsync(first))!);

        var second = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow, idempotencyKey: key));

        second.Should().Be(first);
        (await storage.GetStatsAsync()).Scheduled.Should().Be(0, "no new job is created");
    }

    /// <summary>Two workers enqueue with the same idempotency key at once: one job is stored, both get its id.</summary>
    [Fact]
    public async Task ConcurrentEnqueueWithSameKeyCreatesOneJob()
    {
        var storage = Store;
        if (storage is null) return;
        var key = $"key-{Guid.NewGuid():N}";

        var ids = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
            storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddMinutes(10), idempotencyKey: key)))));

        ids.Distinct().Should().ContainSingle("every caller must get the same job id");
        (await storage.GetStatsAsync()).Scheduled.Should().Be(1);
    }

    /// <summary>If the recurring run's job cannot be created, the claim is undone and the run stays due.</summary>
    [Fact]
    public async Task RecurringClaimIsUndoneWhenJobCannotBeCreated()
    {
        var storage = Store;
        if (storage is null) return;
        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: null));
        var existing = await storage.CreateAsync(TestJobs.Make(DateTimeOffset.UtcNow.AddMinutes(10)));
        var clash = TestJobs.Make(DateTimeOffset.UtcNow, id: existing); // same id: the insert must fail
        var now = DateTimeOffset.UtcNow;

        var act = () => storage.TryClaimRecurringRunAsync("nightly", now, now.AddDays(1), clash);

        await act.Should().ThrowAsync<Exception>();
        (await storage.GetDueRecurringJobsAsync(now)).Should().ContainSingle(d => d.Id == "nightly");
    }

    /// <summary>Re-registering a recurring job with the same schedule (as every app start does) keeps a due run due.</summary>
    [Fact]
    public async Task ReRegisteringUnchangedScheduleKeepsDueRun()
    {
        var storage = Store;
        if (storage is null) return;
        var now = DateTimeOffset.UtcNow;
        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: now.AddMinutes(-5)));

        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: now.AddDays(1)));

        (await storage.GetDueRecurringJobsAsync(now)).Should().ContainSingle(d => d.Id == "nightly");
    }

    /// <summary>Changing the cron expression does take the new next run.</summary>
    [Fact]
    public async Task ChangingCronExpressionResetsNextRun()
    {
        var storage = Store;
        if (storage is null) return;
        var now = DateTimeOffset.UtcNow;
        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: now.AddMinutes(-5)));

        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: now.AddDays(1), cron: "0 3 * * *"));

        (await storage.GetDueRecurringJobsAsync(now)).Should().BeEmpty();
    }

    private static RecurringJobDefinition Nightly(DateTimeOffset? nextRunAt, string cron = "0 2 * * *") => new()
    {
        Id                 = "nightly",
        TypeName           = typeof(object).AssemblyQualifiedName!,
        MethodName         = "ToString",
        ParameterTypeNames = [],
        ArgumentsJson      = "[]",
        CronExpression     = cron,
        NextRunAt          = nextRunAt
    };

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
        await storage.UpsertRecurringJobAsync(Nightly(nextRunAt: null));
        var now  = DateTimeOffset.UtcNow;
        var next = now.AddDays(1);

        var results = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ =>
            storage.TryClaimRecurringRunAsync("nightly", now, next, TestJobs.Make(now.AddMinutes(10)))));

        results.Count(won => won).Should().Be(1);
        (await storage.GetStatsAsync()).Scheduled.Should().Be(1, "only the winner creates a job");
    }
}
