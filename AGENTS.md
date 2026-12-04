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
| `tests/BackgroundJobs.Tests/` | xUnit tests (currently only `InMemoryStorageTests.cs`). |

Dependency direction: `Abstractions` <- `Core` <- `Storage.*`; `Dashboard` -> `Abstractions` only;
`Sample` -> Core, both storages, Dashboard; `Tests` -> Core, Storage.InMemory. `Abstractions` must not depend on `Core`.

Note: the PostgreSQL folder is `BackgroundJobs.Storage.PostgreSQL` but the csproj, namespace, `.slnx` entry and sample
`ProjectReference` use `PostgreSql`. This resolves on Windows (case-insensitive) but will break on case-sensitive file systems.

## Commands (run from repo root)
- Build: `dotnet build BackgroundJobs.slnx` (verified: 0 errors, ~184 analyzer/CS1591 warnings).
- Test: `dotnet test BackgroundJobs.slnx` (verified: 7/7 pass).
- Single test: `dotnet test tests/BackgroundJobs.Tests --filter "FullyQualifiedName~Idempotency"`.
- Run sample: `dotnet run --project samples/BackgroundJobs.Sample.WebApi` (launch profile URL `http://localhost:5180`,
  not 5000 as the README says). Currently crashes at startup on some machines; see Known issues.
- Format check: `dotnet format BackgroundJobs.slnx --verify-no-changes` (runs; currently reports existing diffs/warnings,
  so do not mass-reformat).
- Benchmarks / lint config: none in repo.
- PostgreSQL: `psql "$CONNECTION_STRING" -f src/BackgroundJobs.Storage.PostgreSQL/schema.sql` (unverified; no DB in repo).

## Architecture and job flow
1. Enqueue: `BackgroundJobClient.EnqueueAsync` (`src/BackgroundJobs.Core/BackgroundJobClient.cs`) calls
   `CallExpressionSerializer.Serialize` to turn the lambda into `JobInvocationData` (assembly-qualified type, method name,
   parameter type names, JSON args; `CancellationToken` args serialized as `null`). Builds a `JobRecord` and calls
   `IJobStorage.CreateAsync`. Sync `Enqueue`, `Delete`, `Requeue` wrap async calls with `.GetAwaiter().GetResult()`.
2. Poll: `BackgroundJobServerHostedService` (a `BackgroundService`) ticks on `PeriodicTimer(PollingInterval)`; each tick
   runs `DispatchDueJobsAsync` then `ProcessRecurringJobsAsync`.
3. Claim: `IJobStorage.ClaimDueJobsAsync(queues, batchSize, serverId, lease)` must be atomic; it returns jobs with
   status `Scheduled`/`AwaitingRetry`, `ScheduledAt <= now`, ordered priority desc then `ScheduledAt`, marked `Processing`.
4. Dispatch: a global `SemaphoreSlim(WorkerCount)` plus per-queue semaphores (`QueueConcurrencyLimits`) gate execution;
   jobs run fire-and-forget (`_ = ExecuteJobAsync(...)`).
5. Execute: `JobActivator` creates a DI scope, resolves the type via `ActivatorUtilities.GetServiceOrCreateInstance`, finds
   the method by name + parameter types, deserializes args, injects the live `CancellationToken`, awaits the `Task`.
6. Outcome: success -> `Succeeded`; cancelled via `IJobClient.Cancel` (`JobCancellationRegistry`) -> `Deleted`;
   exception -> `RetryCount++`, then `AwaitingRetry` with `RetryBackoffCalculator.GetDelay` (2^n s, cap 10 min, +0-30% jitter),
   or `MoveToDeadLetterAsync` once `RetryCount > MaxRetries` (default 3).
7. Recurring: `RecurringJobManager.AddOrUpdate` stores a `RecurringJobDefinition` (Cronos, `CronFormat.Standard`, TZ id);
   the worker creates a `JobRecord` for each due definition and advances `NextRunAt`.
8. Telemetry: `JobDiagnostics` (`SourceName = "BackgroundJobs"`) exposes an `ActivitySource` (`job.execute`) and
   counters `background_jobs.enqueued|succeeded|failed|dead_lettered` + histogram `background_jobs.duration_ms`.

DI (`ServiceCollectionExtensions.AddBackgroundJobs`): singletons for `JobActivator`, `JobCancellationRegistry`,
`IJobClient`, `IRecurringJobManager`; hosted service; then the `BackgroundJobsBuilder` callback; finally a fallback
`IJobStorage` factory that throws if no storage provider was registered.

## Conventions
- File-scoped namespaces matching project name; one main type per file; `sealed` classes; primary constructors for DI.
- Public API uses `CancellationToken ct = default`; job methods name it `cancellationToken`.
- Async methods end in `Async`; `BackgroundJobClient` and `JobActivator` use `ConfigureAwait(false)` (the hosted service does not).
- Structured logging with message templates (`{JobId}`); no `LoggerMessage` source generators yet (CA1848 warnings).
- Storage/extension methods: `Use<Provider>(this BackgroundJobsBuilder)` registering `IJobStorage` as singleton,
  defined as a static class in the same file as the provider.
- Aligned `=` in object initializers is the house style.
- Tests: xUnit `[Fact]`, `Method_expected_behavior` snake-ish names, FluentAssertions `.Should()`, a private
  `MakeJob(...)` factory; storage tested directly without the host.
- Jobs are plain classes (no base type/attributes) with an `async Task` method, registered `AddScoped<TJob>()`.

## Where to change X
- New job type (sample): add a class to `samples/BackgroundJobs.Sample.WebApi/Jobs/`, register `AddScoped<T>()` in
  `Program.cs`, enqueue via `IJobClient` from an endpoint.
- New storage provider: new project `src/BackgroundJobs.Storage.<Name>/` referencing Abstractions + Core, implement all
  12 `IJobStorage` members (claim must be atomic), add `Use<Name>()` extension, add to `BackgroundJobs.slnx`.
- New column / JobRecord field: `src/BackgroundJobs.Abstractions/JobRecord.cs`, then `InMemoryJobStorage`,
  `PostgreSqlJobStorage` (INSERT, `Map`, update SQL) and `schema.sql`.
- New server option: `BackgroundJobServerOptions.cs`, consumed in `BackgroundJobServerHostedService.cs`.
- New dashboard endpoint: `src/BackgroundJobs.Dashboard/DashboardEndpoints.cs` (route group; HTML in `DashboardHtml.Page`).
- New metric/trace: `src/BackgroundJobs.Core/JobDiagnostics.cs`, record it in the hosted service or client.
- New test: add `[Fact]` methods to `tests/BackgroundJobs.Tests/` (new file per area is fine).

## Known issues (observed, not fixed)
- `BackgroundJobServerOptions.ServerId` slices `[..48]`; when `MachineName:Pid:Guid` is shorter than 48 chars the options
  constructor throws `ArgumentOutOfRangeException` and the host fails to start (reproduced with the sample).
- Lease expiry is recorded but never used: claims only pick status 0/4, so `Processing` jobs orphaned by a crash are not
  re-claimed (README claims otherwise). `JobStatus.Failed` is never assigned.
- PostgreSQL `Map` does not read `created_at`, `started_at`, `completed_at`, `recurring_job_id`, `idempotency_key`,
  `lease_expires_at`.
- No tests cover Core execution, PostgreSQL, Dashboard or recurring jobs.

## Guardrails
- Do not commit `bin/`, `obj/`, `.vs/`, `*.user` (all gitignored, including the untracked root `bin/` and `obj/`).
- Keep package versions in `Directory.Packages.props` only; csproj `PackageReference`s have no `Version`.
- Treat everything in `BackgroundJobs.Abstractions` (interfaces, `JobRecord` shape, enum numeric values) as public API;
  enum ints are persisted in PostgreSQL and the dashboard JS indexes them by value.
- Keep `schema.sql` in sync with `PostgreSqlJobStorage` SQL and with the `WHERE status IN (0, 4)` partial index.
- Before finishing: `dotnet build BackgroundJobs.slnx` (no new errors) and `dotnet test BackgroundJobs.slnx` (all green).
