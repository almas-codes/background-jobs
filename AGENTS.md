# AGENTS.md

## Purpose
BackgroundJobs.NET is a small, Hangfire-style background job library for ASP.NET Core / generic-host apps. Callers enqueue
strongly-typed lambdas (`jobs.Enqueue<T>(x => x.DoAsync(arg, ct))`); a hosted service polls a pluggable `IJobStorage`,
claims due jobs atomically, runs them via DI, and handles delays, cron recurrence, priorities, per-queue concurrency,
retries with backoff, idempotency keys, dead-lettering, cooperative cancellation, a minimal dashboard and OpenTelemetry.

## Tech stack
- .NET 10 (`net10.0`, SDK 10.0.x), C# `latest`, nullable + implicit usings on, `AnalysisLevel=latest-recommended`,
  XML doc generation on, `TreatWarningsAsErrors=false` (all in `Directory.Build.props`).
- Central package management in `Directory.Packages.props`: Microsoft.Extensions.* 9.0.0, Cronos 0.9.0, Npgsql 9.0.2,
  xUnit 2.9.3, FluentAssertions 8.2.0, coverlet 6.0.4, Microsoft.AspNetCore.OpenApi 9.0.0.
- Solution file is `BackgroundJobs.slnx` (XML solution format; there is no `.sln`). No CI workflows, Docker, or `.editorconfig`.

## Repo map
| Path | Responsibility |
|---|---|
| `src/BackgroundJobs.Abstractions/` | Public contracts: `IJobClient`, `IRecurringJobManager`, `IJobStorage`, `JobRecord`, `RecurringJobDefinition`, `JobStatus`, `JobPriority`. |
| `src/BackgroundJobs.Core/` | Engine: client, expression serializer, activator, hosted worker, options, backoff, diagnostics, DI (`AddBackgroundJobs`). |
| `src/BackgroundJobs.Storage.InMemory/` | `InMemoryJobStorage` + `UseInMemoryStorage()`. Dev/test only. |
| `src/BackgroundJobs.Storage.PostgreSQL/` | `PostgreSqlJobStorage` (raw Npgsql, `FOR UPDATE SKIP LOCKED`) + `UsePostgreSql()`; `schema.sql` must be applied manually. |
| `src/BackgroundJobs.Dashboard/` | `MapBackgroundJobsDashboard()` Minimal API endpoints + inline HTML page. |
| `samples/BackgroundJobs.Sample.WebApi/` | Runnable demo app (InMemory storage, dashboard at `/jobs`, sample jobs in `Jobs/`). |
| `tests/BackgroundJobs.Tests/` | xUnit tests: `InMemoryStorageTests` (store rules), `StoreContract` run by `InMemoryLeaseReclaimTests` and `PostgreSqlLeaseReclaimTests`, `PostgreSqlSchemaTests`, `WorkerStartupTests` (DI, server id, end-to-end worker run), `WorkerFailureTests` (heartbeat failure, lost lease, shutdown; `HookedStorage` wraps the in-memory store to fake renewal results). `PostgreSqlTestDatabase` creates and drops a throwaway DB. |

Dependency direction: `Abstractions` <- `Core` <- `Storage.*`; `Dashboard` -> `Abstractions` only;
`Sample` -> Core, both storages, Dashboard; `Tests` -> Core, Storage.InMemory. `Abstractions` must not depend on `Core`.

Note: the PostgreSQL folder is `BackgroundJobs.Storage.PostgreSQL` but the csproj file and namespace use `PostgreSql`
(`BackgroundJobs.Storage.PostgreSql.csproj`). Paths in `.slnx` and `ProjectReference`s must match this casing exactly.

## Commands (run from repo root)
- Build: `dotnet build BackgroundJobs.slnx` (verified: 0 errors, 0 warnings; was 184 before the warning cleanup).
- Test: `dotnet test BackgroundJobs.slnx` (verified: 48/48 pass, with and without PostgreSQL; PostgreSQL tests pass vacuously without `BACKGROUNDJOBS_PG_ADMIN`).
- PostgreSQL tests: set `BACKGROUNDJOBS_PG_ADMIN` to an admin connection string (never write the password into a file);
  exclude them with `--filter "Category!=PostgreSQL"`.
- Single test: `dotnet test tests/BackgroundJobs.Tests --filter "FullyQualifiedName~IdempotencyKey"`.
- Run sample: `dotnet run --project samples/BackgroundJobs.Sample.WebApi` (launch profile URL `http://localhost:5180`,
  dashboard at `/jobs`; verified starting).
- Format check: `dotnet format BackgroundJobs.slnx --verify-no-changes` (runs; currently reports existing diffs/warnings,
  so do not mass-reformat).
- Benchmarks / lint config: none in repo.
- PostgreSQL schema (verified against local server, idempotent): `psql "$CONNECTION_STRING" -v ON_ERROR_STOP=1 -f src/BackgroundJobs.Storage.PostgreSQL/schema.sql`.

## Architecture and job flow
1. Enqueue: `BackgroundJobClient.EnqueueAsync` (`src/BackgroundJobs.Core/BackgroundJobClient.cs`) calls
   `CallExpressionSerializer.Serialize` to turn the lambda into `JobInvocationData` (assembly-qualified type, method name,
   parameter type names, JSON args; `CancellationToken` args serialized as `null`). Builds a `JobRecord` and calls
   `IJobStorage.CreateAsync`. Sync `Enqueue`, `Delete`, `Requeue` wrap async calls with `.GetAwaiter().GetResult()`.
2. Poll: `BackgroundJobServerHostedService` (a `BackgroundService`) ticks on `PeriodicTimer(PollingInterval)`; each tick
   runs `DispatchDueJobsAsync` then `ProcessRecurringJobsAsync`.
3. Claim: `IJobStorage.ClaimDueJobsAsync(queues, batchSize, serverId, lease)` must be atomic; it returns jobs that are either
   `Scheduled`/`AwaitingRetry` with `ScheduledAt <= now`, or `Processing` with `LeaseExpiresAt <= now` (re-claim of orphans).
   Claimed jobs are marked `Processing`, `ClaimedBy = serverId`, `LeaseExpiresAt = now + lease`, and get a new
   `LeaseToken` (GUID); ordered priority desc, `ScheduledAt`.
   Fencing: `UpdateAsync`, `MoveToDeadLetterAsync` and `RenewLeaseAsync` take the claimed `JobRecord` and apply only while the
   row is still `Processing` with the same `ClaimedBy` + `LeaseToken`; they return `false` otherwise. A record with
   `LeaseToken = null` is an unfenced admin write (`Requeue` clears the token for this).
4. Dispatch: a global `SemaphoreSlim(WorkerCount)` plus per-queue semaphores (`QueueConcurrencyLimits`) gate execution;
   jobs run fire-and-forget (`_ = ExecuteJobAsync(...)`), which releases both slots in its own `finally` and logs any
   storage error. A claimed job with no free slot is released back to `Scheduled`.
   While a job runs (`RunAttemptAsync`), `RenewLeaseWhileRunningAsync` calls `IJobStorage.RenewLeaseAsync` every
   `LeaseDuration / 3`. A renewal that throws is logged and retried next tick. A refused renewal (another worker re-claimed
   the job) cancels the job's token and its outcome is not written (`SaveOutcomeAsync`).
5. Execute: `JobActivator` creates a DI scope, resolves the type via `ActivatorUtilities.GetServiceOrCreateInstance`, finds
   the method by name + parameter types, deserializes args, injects the live `CancellationToken`, awaits the `Task`.
6. Outcome: success -> `Succeeded`; cancelled via `IJobClient.Cancel` (`JobCancellationRegistry`) -> `Deleted`;
   exception -> `RetryCount++`, then `AwaitingRetry` with `RetryBackoffCalculator.GetDelay` (2^n s, cap 10 min, +0-30% jitter),
   or `MoveToDeadLetterAsync` once `RetryCount > MaxRetries` (default 3). Server shutdown -> released to `Scheduled` with
   no `RetryCount` change; `StopAsync` then waits for running jobs (by taking every global slot), bounded by the host token.
7. Recurring: `RecurringJobManager.AddOrUpdate` stores a `RecurringJobDefinition` (Cronos, `CronFormat.Standard`, TZ id);
   an upsert keeps the stored `NextRunAt` unless the cron expression or time zone changed. The worker builds a `JobRecord`
   for each due definition and calls `TryClaimRecurringRunAsync(id, now, next, job)`, which claims the run and inserts the
   job atomically (PostgreSQL: one `WITH ... UPDATE ... INSERT` statement; in-memory: under the lock).
8. Telemetry: `JobDiagnostics` (`SourceName = "BackgroundJobs"`) exposes an `ActivitySource` (`job.execute`) and
   counters `background_jobs.enqueued|succeeded|failed|dead_lettered` + histogram `background_jobs.duration_ms`.

DI (`ServiceCollectionExtensions.AddBackgroundJobs`): singletons for `JobActivator`, `JobCancellationRegistry`,
`IJobClient`, `IRecurringJobManager`; hosted service; then the `BackgroundJobsBuilder` callback; finally a fallback
`IJobStorage` factory that throws if no storage provider was registered.

## Conventions
- File-scoped namespaces matching project name; one main type per file; `sealed` classes; primary constructors for DI.
- Public API uses `CancellationToken ct = default`; job methods name it `cancellationToken`.
- Async methods end in `Async`; `BackgroundJobClient` and `JobActivator` use `ConfigureAwait(false)` (the hosted service does not).
- Structured logging with message templates (`{JobId}`) via `[LoggerMessage]` partial methods (CA1848/CA1873 clean).
  Do not pass computed values such as `string.Join` into log calls (CA1873).
- Storage/extension methods: `Use<Provider>(this BackgroundJobsBuilder)` registering `IJobStorage` as singleton,
  defined as a static class in the same file as the provider.
- Aligned `=` in object initializers is the house style.
- Tests: xUnit `[Fact]`, `MethodExpectedBehavior` names (no underscores: CA1707), FluentAssertions `.Should()`,
  `TestJobs.Make(...)` factory; storage tested directly without the host. Shared store rules go in an abstract contract
  class (`StoreContract`) that each store's test class inherits. Test project has `GenerateDocumentationFile=false`.
- Public API members are documented with `<summary>` (CS1591 must stay at 0). Do not add `#pragma` or blanket NoWarn.
- Jobs are plain classes (no base type/attributes) with an `async Task` method, registered `AddScoped<TJob>()`.

## Where to change X
- New job type (sample): add a class to `samples/BackgroundJobs.Sample.WebApi/Jobs/`, register `AddScoped<T>()` in
  `Program.cs`, enqueue via `IJobClient` from an endpoint.
- New storage provider: new project `src/BackgroundJobs.Storage.<Name>/` referencing Abstractions + Core, implement all
  14 `IJobStorage` members (claim must be atomic, re-claim expired leases and issue a new lease token; a re-claim
  increments `RetryCount` and dead-letters past `MaxRetries` in the same step; an idempotency key stays taken while its job
  exists, whatever its status; renewal and status
  writes must be fenced on `ClaimedBy` + `LeaseToken`; the recurring claim must insert its job in the same step),
  add `Use<Name>()` extension, add to `BackgroundJobs.slnx`, and run the contract tests against it.
- New column / JobRecord field: `src/BackgroundJobs.Abstractions/JobRecord.cs`, then `InMemoryJobStorage`,
  `PostgreSqlJobStorage` (INSERT, `Map`, update SQL) and `schema.sql`.
- New server option: `BackgroundJobServerOptions.cs`, consumed in `BackgroundJobServerHostedService.cs`.
- New dashboard endpoint: `src/BackgroundJobs.Dashboard/DashboardEndpoints.cs` (route group; HTML in `DashboardHtml.Page`).
- New metric/trace: `src/BackgroundJobs.Core/JobDiagnostics.cs`, record it in the hosted service or client.
- New test: add `[Fact]` methods to `tests/BackgroundJobs.Tests/` (new file per area is fine).

## Known issues (observed, not fixed)
- Execution is at-least-once: a worker that stalls past its lease can run alongside the re-claiming worker until its next
  renewal is refused. Its writes are fenced, but the job body may run twice.
- A job re-claimed after a hard crash restarts from scratch; a re-claim counts toward `MaxRetries`, so a job that
  keeps crashing its worker is dead-lettered by the claim.
- `JobStatus.Failed` is never assigned.
- PostgreSQL `Map` does not read `created_at`, `started_at`, `completed_at`, `recurring_job_id`, `idempotency_key`.
- Not tested: Dashboard endpoints, recurring scheduling through the running worker, and retry/dead-letter paths through
  the running worker.

## Guardrails
- Do not commit `bin/`, `obj/`, `.vs/`, `*.user` (all gitignored, including the untracked root `bin/` and `obj/`).
- Keep package versions in `Directory.Packages.props` only; csproj `PackageReference`s have no `Version`.
- Treat everything in `BackgroundJobs.Abstractions` (interfaces, `JobRecord` shape, enum numeric values) as public API;
  enum ints are persisted in PostgreSQL and the dashboard JS indexes them by value.
- Keep `schema.sql` in sync with `PostgreSqlJobStorage` SQL and with both partial indexes: `idx_bg_jobs_poll`
  (`WHERE status IN (0, 4)`, due work) and `idx_bg_jobs_lease` (`WHERE status = 1`, re-claim).
- `TryClaimRecurringRunAsync` is the atomic claim for cron runs and inserts the run's job in the same step; never split them.
- `InMemoryJobStorage` stores and returns copies and does everything under one lock; never hand out stored instances.
- `schema.sql` adds `lease_token` with `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` so existing databases upgrade by re-running it.
- PostgreSQL `CreateAsync` returns the existing job id on an idempotency-key conflict (was returning a new unused id).
- Adding an `IJobStorage` member is a breaking change for custom providers (`RenewLeaseAsync` was added this way).
- Package changes this round: `Microsoft.Extensions.DependencyInjection` 9.0.0 added as a test-only reference (version in
  `Directory.Packages.props`). `Xunit.Sdk.SkipException` is not used: xUnit 2.9 has no dynamic skip, so PostgreSQL tests return early.
- Before finishing: `dotnet build BackgroundJobs.slnx` (0 errors, 0 warnings) and `dotnet test BackgroundJobs.slnx` (all green).
