# background-jobs: a small, readable job runner for .NET

**background-jobs** is a small, readable background job runner for ASP.NET Core and .NET 10. You enqueue strongly typed method calls, and a hosted worker runs them with delays, cron schedules, retries with backoff, dead-lettering, and leases that let another worker take over a job if its worker dies. It stores jobs in memory for development or in PostgreSQL for production.

[![.NET 10](https://img.shields.io/badge/.NET-10.0-512BD4.svg)](https://dotnet.microsoft.com/)

> **How this differs from [DotnetJobKit](https://github.com/almas-codes/DotnetJobKit):** DotnetJobKit is the fuller, production-oriented library (MIT licensed, with transactional enqueue and more storage providers). This repository is its minimal teaching version: the smallest correct job runner, with each concept in an easy-to-find place. Read it to understand how a job queue works, or use it when you want a small codebase you can fully read.

## Features

- **Typed enqueue**: `jobs.Enqueue<T>(x => x.ExecuteAsync(...))` serializes the call; no string keys or base classes.
- **Delayed and scheduled jobs**: `delay:` or `enqueueAt:`.
- **Cron recurring jobs**: standard cron expressions with a time zone (via Cronos). Each occurrence is claimed once, even with several servers.
- **Retries with exponential backoff and jitter**: 2^n seconds, capped at 10 minutes, plus up to 30% jitter.
- **Dead-letter state**: a job that fails more than `MaxRetries` times, or keeps crashing its worker, is kept for inspection.
- **Leases and crash recovery**: a running job renews its lease; if its worker dies, another worker re-claims the job after the lease expires. A lease token fences the old worker out.
- **Graceful shutdown**: running jobs are cancelled and handed back without counting a failed attempt.
- **Priorities and queue limits**: `Low`, `Normal`, `High`, `Critical`, plus per-queue concurrency limits.
- **Idempotency keys**: enqueuing twice with the same key returns the first job's id.
- **Cooperative cancellation**: `IJobClient.Cancel` signals the running job's `CancellationToken`.
- **Dashboard**: a minimal page at `/jobs` that refreshes every 2 seconds, with requeue, cancel, and delete actions.
- **OpenTelemetry**: a `job.execute` activity source and counters and a histogram under the `BackgroundJobs` meter.
- **Storage**: in-memory (development and tests) or PostgreSQL (`FOR UPDATE SKIP LOCKED`).

Not included: other databases (SQL Server, MySQL, Redis), transactional enqueue, and dashboard authentication (add `.RequireAuthorization()` yourself).

## Why it is small

- **About 1,500 lines of source** across five library projects, including the dashboard. You can read the whole engine in an afternoon.
- **A clear home for each concept.** The job, the store contract, the claim, the lease, the attempt, the retry, and the dead letter can each be found from one table (see [Concepts](#concepts)). Most live in one file; the ones every store implements (Store, Claim, Lease) span the contract and the two stores.
- **One worker loop.** [`BackgroundJobServerHostedService.cs`](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs) polls, claims, dispatches, retries, and schedules recurring jobs. There is no plugin system between those steps.
- **The store contract is the only extension point.** [`IJobStorage`](src/BackgroundJobs.Abstractions/IJobStorage.cs) has 14 members. Claiming is atomic and expired leases are re-claimed; everything else is shared code.
- **No magic.** Jobs are plain classes with an `async Task` method, resolved from dependency injection. There are no attributes, base types, or code generation.

## Why it's the right choice to learn from

- **The runner is five small library projects.** Abstractions, Core, two storage providers, and the dashboard. You learn how the pieces of a job queue connect without tracing through a large framework.
- **Each concept has one home.** The [Concepts](#concepts) table names the file for each idea, such as the lease or the retry. You learn to follow one idea from its definition to its code.
- **Lease re-claim is tested with two workers.** `ExpiredLeaseIsReclaimedByAnotherWorker` in [StoreContract.cs](tests/BackgroundJobs.Tests/StoreContract.cs) lets worker A claim a job, lets its lease expire, and has worker B take it over. The same test runs against the in-memory store, and against PostgreSQL when `BACKGROUNDJOBS_PG_ADMIN` is set. You learn what crash recovery looks like in a test.
- **One interface, two stores.** [`IJobStorage`](src/BackgroundJobs.Abstractions/IJobStorage.cs) has 14 members, and the in-memory and PostgreSQL stores both implement it and run the same contract tests. You learn where shared logic ends and storage-specific code begins.
- **A fencing token stops a stalled worker.** Each claim gets a new `LeaseToken`, and status and renewal writes apply only while the token still matches. `WorkerThatLostItsLeaseCannotOverwriteTheJob` in [StoreContract.cs](tests/BackgroundJobs.Tests/StoreContract.cs) has worker A stall past its lease, worker B finish the job, and worker A's late write get refused. You learn why a lease alone is not enough.

## How it compares

| Option | What it is | Pick it instead when |
|---|---|---|
| [DotnetJobKit](https://github.com/almas-codes/DotnetJobKit) | The production-oriented library from the same author. MIT licensed, with transactional enqueue and more storage providers. This repository is its teaching version. | You want this same model in production, or you need transactional enqueue or a storage provider this repository does not have. |
| [Hangfire](https://www.hangfire.io/) | A widely used background job library for .NET with several storage providers (SQL Server among them), a built-in dashboard, and batches and continuations. Its core is free, and some features require a paid plan. | You want a mature library with a full dashboard, a larger set of storage options, and a long track record in production. |
| [Quartz.NET](https://www.quartz-scheduler.net/) | A port of the Quartz job scheduler. It focuses on scheduling: triggers, cron expressions, and calendars, with in-memory or database-backed job stores. | Your main need is complex schedules, such as misfire rules and calendar exclusions, more than a queue of one-off jobs enqueued from code. |

This repository is not production-hardened. It has no SQL Server storage, no transactional enqueue, and no dashboard authentication, and its dashboard is a single minimal page without authentication. Its value is that you can read all of it.

## Key facts

| | |
|---|---|
| .NET version | .NET 10 (`net10.0`) |
| Tests | 48 passing (`dotnet test BackgroundJobs.slnx`). The PostgreSQL tests pass without checking anything unless `BACKGROUNDJOBS_PG_ADMIN` is set |
| License | MIT, see [LICENSE](LICENSE) |

## Who it is for

- **Students** learning how job queues work, with leases, retries, and at-least-once execution each in code they can read and run.
- **Developers** who want to understand what a job runner does before they depend on one.
- **Teams prototyping** background work who want a small, working runner, and who plan to move to a larger one such as DotnetJobKit or Hangfire once their requirements are clear.

## Quick start

Clone the repository, then run the sample (it uses in-memory storage and needs no database):

```powershell
git clone https://github.com/almas-codes/background-jobs
cd background-jobs
dotnet run --project samples/BackgroundJobs.Sample.WebApi
```

The sample listens on `http://localhost:5180`. Open **http://localhost:5180/jobs** for the dashboard, then try:

```powershell
# Welcome email with a 5-second delay; repeating the call returns the same job id
curl.exe -X POST http://localhost:5180/users/alice/welcome-email

# High-priority instant email
curl.exe -X POST http://localhost:5180/users/alice/instant-email

# Register a daily report at 06:00 UTC
curl.exe -X POST http://localhost:5180/reports/daily

# Watch a job fail, retry, and dead-letter
curl.exe -X POST http://localhost:5180/demo/failing-job
```

These four calls were run against the sample and returned `202` or `200` as shown.

## Concepts

Read them in this order. Most concepts live in one file; Store, Claim and Lease are implemented once per store.

| Concept | What it means | Where it is implemented |
|---|---|---|
| Job | A plain class plus the method call to run, stored as data | `JobRecord` in [JobRecord.cs](src/BackgroundJobs.Abstractions/JobRecord.cs); the call is captured by [CallExpressionSerializer.cs](src/BackgroundJobs.Core/CallExpressionSerializer.cs) |
| Store | The persistence contract. Each provider is one class | [IJobStorage.cs](src/BackgroundJobs.Abstractions/IJobStorage.cs), [InMemoryJobStorage.cs](src/BackgroundJobs.Storage.InMemory/InMemoryJobStorage.cs), [PostgreSqlJobStorage.cs](src/BackgroundJobs.Storage.PostgreSQL/PostgreSqlJobStorage.cs) |
| Claim | A worker takes ownership of runnable jobs atomically | `ClaimDueJobsAsync` in each store: a lock in memory, `FOR UPDATE SKIP LOCKED` in PostgreSQL |
| Lease | A claim with an expiry time and a token. A running job renews it; if its worker dies, it runs out and another worker may re-claim the job. Each claim gets a new `LeaseToken`, and every write made under a claim (status, renewal) checks it, so a worker that lost its lease cannot overwrite the job. When a renewal is refused, the worker cancels the job and discards its result | `ClaimedBy`, `LeaseExpiresAt` and `LeaseToken` in [JobRecord.cs](src/BackgroundJobs.Abstractions/JobRecord.cs); renewal in `RenewLeaseWhileRunningAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs); expiry and fencing rules in `IsClaimable` and `HoldsLease` ([InMemoryJobStorage.cs](src/BackgroundJobs.Storage.InMemory/InMemoryJobStorage.cs)) and the claim and update SQL ([PostgreSqlJobStorage.cs](src/BackgroundJobs.Storage.PostgreSQL/PostgreSqlJobStorage.cs)) |
| Attempt | One run of a job. A failed attempt increments `RetryCount`. A shutdown is not a failure: the job is handed back as `Scheduled` and the attempt is not counted | `RunAttemptAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs) |
| Retry | A failed attempt waits for a backoff delay, then runs again | [RetryBackoffCalculator.cs](src/BackgroundJobs.Core/RetryBackoffCalculator.cs), used in `ExecuteJobAsync` |
| Dead letter | A job that used up more than `MaxRetries` attempts. Kept for inspection | `MoveToDeadLetterAsync` in [IJobStorage.cs](src/BackgroundJobs.Abstractions/IJobStorage.cs), called from `RunAttemptAsync`; for jobs that keep crashing their worker, `ClaimDueJobsAsync` in each store |
| Activation | Resolves the job class from DI and invokes the method | [JobActivator.cs](src/BackgroundJobs.Core/JobActivator.cs) |
| Worker loop | Polls the store, claims a batch, runs jobs under concurrency limits | `DispatchDueJobsAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs) |
| Recurring job | A cron definition that creates a job each time it is due. Claiming the run and creating its job is one atomic step | [RecurringJobManager.cs](src/BackgroundJobs.Core/RecurringJobManager.cs), `ProcessRecurringJobsAsync`, `TryClaimRecurringRunAsync` in each store |
| Wiring | `AddBackgroundJobs` and the storage extension methods | [ServiceCollectionExtensions.cs](src/BackgroundJobs.Core/ServiceCollectionExtensions.cs) |

**Guarantees and limits**

- While a lease is live, no other worker can claim its job. A running job renews its lease every third of `LeaseDuration` (default 5 minutes).
- Execution is **at-least-once**. If a worker stalls past its lease, another worker may run the job while the first is still running. The first worker's writes are refused once the job is re-claimed, and its job is cancelled when its next renewal is refused, but the job body may still have run twice. Make job bodies idempotent.
- On shutdown the worker cancels running jobs, hands them back as `Scheduled` without counting an attempt, and waits for them in `StopAsync` (for as long as the host's shutdown timeout allows).
- A heartbeat that fails (for example, the database is down) is logged and retried; it never costs a worker slot.
- A re-claim (the lease expired, so the worker probably died) counts as an attempt. A job that kills its worker on every run is dead-lettered once it passes `MaxRetries`, with the reason "Lease expired too many times".
- An idempotency key stays taken while its job is stored, whatever its status (dead-lettered included), in both stores.

## Example

A job is a plain class. This is the sample's `EmailJob`, abridged from [EmailJob.cs](samples/BackgroundJobs.Sample.WebApi/Jobs/EmailJob.cs):

```csharp
public sealed class EmailJob(ILogger<EmailJob> logger)
{
    public async Task ExecuteAsync(string userId, CancellationToken cancellationToken)
    {
        // ... send the email ...
        await Task.Delay(1500, cancellationToken);
    }
}
```

Register it and enqueue it. The sample [Program.cs](samples/BackgroundJobs.Sample.WebApi/Program.cs) does the same, with a different setup:

```csharp
builder.Services.AddBackgroundJobs(jobs =>
{
    jobs.UseInMemoryStorage();
    jobs.Configure(o => o.Queues = ["default", "emails", "critical"]);
});
builder.Services.AddScoped<EmailJob>();

// later, in an endpoint or service that has IJobClient:
var jobId = jobs.Enqueue<EmailJob>(
    x => x.ExecuteAsync(userId, CancellationToken.None),
    delay: TimeSpan.FromSeconds(5),
    queue: "emails",
    idempotencyKey: $"welcome-{userId}");
```

For a cron job, call `IRecurringJobManager.AddOrUpdate<EmailJob>("nightly", x => x.ExecuteAsync("all", CancellationToken.None), "0 2 * * *")` once at startup.

## PostgreSQL setup

Verified against PostgreSQL 17 on localhost, using a throwaway database.

1. Create the database and apply the schema. The script is idempotent, so running it again is safe (re-run it after upgrading; it adds new columns such as `lease_token`):

   ```powershell
   $env:PGPASSWORD = "<your-password>"
   psql -h localhost -U postgres -c "CREATE DATABASE background_jobs"
   psql -h localhost -U postgres -d background_jobs -v ON_ERROR_STOP=1 -f src/BackgroundJobs.Storage.PostgreSQL/schema.sql
   ```

2. Switch the storage in your `Program.cs`:

   ```csharp
   jobs.UsePostgreSql(builder.Configuration.GetConnectionString("Postgres")!);
   ```

The provider uses `FOR UPDATE SKIP LOCKED`, so several instances can poll the same table without blocking each other. In a verification run, two worker processes shared one table: all 301 jobs ran exactly once, and a job whose worker was killed was re-claimed after its lease expired. See [Testing](#testing).

## Testing

```powershell
dotnet test BackgroundJobs.slnx
```

The 48 tests cover:

- the store rules for in-memory and PostgreSQL: expired leases are re-claimed, live leases are not, a job that never finishes is dead-lettered after too many re-claims, an idempotency key stays taken after dead-lettering, renewal extends a lease, only the owner can renew, a worker that lost its lease cannot overwrite the job, concurrent claims never return the same job, idempotency keys return the first id (also under concurrent enqueue), concurrent recurring claims have one winner and create one job, a failed recurring insert leaves the run due, and re-registering an unchanged schedule keeps a due run;
- the in-memory store: a caller's unsaved changes are invisible to other pollers;
- the schema script: it runs twice and creates the lease index;
- the hosted worker: an end-to-end run, a failing heartbeat does not leak worker slots, a lost lease cancels the job without writing its result, and shutdown releases a running job without counting an attempt;
- startup: DI wiring and a unique server id.

The PostgreSQL tests (category `PostgreSQL`) need an admin connection string. Without one they return immediately, so they pass without checking anything. To run them, set the variable; each test creates and drops its own throwaway database:

```powershell
$env:BACKGROUNDJOBS_PG_ADMIN = "Host=localhost;Port=5432;Username=postgres;Password=<your-password>"
dotnet test BackgroundJobs.slnx
```

## FAQ

**What is the simplest way to run background jobs in .NET?**
Register the engine with `AddBackgroundJobs(jobs => jobs.UseInMemoryStorage())`, add a job class with an `async Task` method, and call `IJobClient.Enqueue`. The worker runs as a hosted service in the same process. See [Quick start](#quick-start).

**How does a job queue lease work?**
When a worker claims a job, the store records the worker's id and a `LeaseExpiresAt` time. The worker renews that time every third of `LeaseDuration`. If the worker crashes, renewals stop, the lease expires, and any worker can claim the job again. The rules are in [Concepts](#concepts).

**Can two servers run the same job at the same time?**
Not while the lease is live. The claim is atomic: in memory with a lock, in PostgreSQL with `FOR UPDATE SKIP LOCKED`. Only after a lease expires can another worker take the job, which is why execution is at-least-once. The lease token then keeps the old worker from overwriting the new one's result. Make job bodies idempotent.

**What happens when a job fails?**
The attempt count increases and the job waits `2^n` seconds (capped at 10 minutes, with up to 30% jitter) before it runs again. After more than `MaxRetries` failures (default 3) the job moves to the dead-letter state, where the dashboard can show it and `Requeue` can retry it.

**How do I run a job every night?**
Call `IRecurringJobManager.AddOrUpdate<T>(id, call, "0 2 * * *", timeZoneId: "UTC")`. Registering the same id again updates the schedule. Each occurrence is claimed once, even when several servers poll.

**Do I need PostgreSQL?**
No. In-memory storage is the default and needs no setup, but jobs are lost when the process stops. Use PostgreSQL when jobs must survive restarts or when several instances share a queue.

**Is this a replacement for Hangfire or DotnetJobKit?**
It is a small, complete runner for learning and for small services. It has no SQL Server storage, no transactional enqueue, and a simpler dashboard than Hangfire. For a fuller library, see [DotnetJobKit](https://github.com/almas-codes/DotnetJobKit).

## Roadmap

Known gaps, in rough priority order:

- **Full PostgreSQL mapping.** `created_at`, `started_at`, `completed_at`, `recurring_job_id` and `idempotency_key` are not read back into `JobRecord`.
- **Tests for the dashboard and failure paths** through the running worker.

## License

There is no license file in this repository yet, so the code is not licensed for reuse. Add a `LICENSE` file before accepting outside use.

---

*Built by Almas Khan.*
