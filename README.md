# BackgroundJobs.NET

The small, readable teaching version of a job runner: the smallest correct implementation, with each concept in one file. It is built for .NET 10 and works as a real library too.

I got tired of Hangfire's SQL Server lock-in and the XML config nightmare in Quartz.NET. So I built this — a strongly-typed, provider-agnostic background job system that you can drop into any ASP.NET Core app and be running jobs in under five minutes.

## What you get

| Feature | Details |
|---|---|
| Fire-and-forget jobs | `jobs.Enqueue<T>(x => x.DoWork())` |
| Delayed jobs | `delay: TimeSpan.FromMinutes(5)` |
| Cron recurring jobs | Full cron syntax via Cronos |
| Retry with exponential backoff + jitter | Auto-configured, never storms |
| Cooperative cancellation | Jobs observe `CancellationToken`, cancel cleanly |
| Priority queues | Low / Normal / High / Critical |
| Per-queue concurrency limits | `options.QueueConcurrencyLimits["critical"] = 2` |
| Idempotency keys | Safe for webhook retries |
| Dead-letter queue | Permanently failed jobs saved for inspection |
| Built-in real-time dashboard | No extra package — open `/jobs` |
| OpenTelemetry traces + metrics | Wire into Prometheus/Grafana with two lines |
| Pluggable storage | InMemory → PostgreSQL → SQL Server / MySQL / Redis |

## Solution layout

```
BackgroundJobs.slnx
Directory.Build.props              (.NET 10, nullable, analyzers)
src/
  BackgroundJobs.Abstractions/     interfaces + models — zero dependencies
  BackgroundJobs.Core/             engine, worker, client, DI extensions
  BackgroundJobs.Storage.InMemory/ thread-safe in-memory provider
  BackgroundJobs.Storage.PostgreSQL/ FOR UPDATE SKIP LOCKED, raw Npgsql
  BackgroundJobs.Dashboard/        Minimal API endpoints + inline HTML
samples/
  BackgroundJobs.Sample.WebApi/    runnable demo — clone and F5
tests/
  BackgroundJobs.Tests/            xUnit + FluentAssertions (see "Running the tests")
```

## Concepts

Each concept lives in one file. Read them in this order.

| Concept | What it means | Where it is implemented |
|---|---|---|
| Job | A plain class plus the method call to run, stored as data | `JobRecord` in [JobRecord.cs](src/BackgroundJobs.Abstractions/JobRecord.cs); the call is captured by [CallExpressionSerializer.cs](src/BackgroundJobs.Core/CallExpressionSerializer.cs) |
| Store | The persistence contract. Each provider is one class | [IJobStorage.cs](src/BackgroundJobs.Abstractions/IJobStorage.cs), [InMemoryJobStorage.cs](src/BackgroundJobs.Storage.InMemory/InMemoryJobStorage.cs), [PostgreSqlJobStorage.cs](src/BackgroundJobs.Storage.PostgreSQL/PostgreSqlJobStorage.cs) |
| Claim | A worker takes ownership of runnable jobs atomically | `ClaimDueJobsAsync` in each store: a lock in memory, `FOR UPDATE SKIP LOCKED` in PostgreSQL |
| Lease | A claim with an expiry time. A running job renews it; if its worker dies, it runs out and another worker may re-claim the job | `ClaimedBy` and `LeaseExpiresAt` in [JobRecord.cs](src/BackgroundJobs.Abstractions/JobRecord.cs); renewal in `RenewLeaseWhileRunningAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs); expiry rules in `IsClaimable` ([InMemoryJobStorage.cs](src/BackgroundJobs.Storage.InMemory/InMemoryJobStorage.cs)) and the claim SQL ([PostgreSqlJobStorage.cs](src/BackgroundJobs.Storage.PostgreSQL/PostgreSqlJobStorage.cs)) |
| Attempt | One run of a job. A failed attempt increments `RetryCount` | `ExecuteJobAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs) |
| Retry | A failed attempt waits for a backoff delay, then runs again | [RetryBackoffCalculator.cs](src/BackgroundJobs.Core/RetryBackoffCalculator.cs), used in `ExecuteJobAsync` |
| Dead letter | A job that failed more than `MaxRetries` times. Kept for inspection | `MoveToDeadLetterAsync` in [IJobStorage.cs](src/BackgroundJobs.Abstractions/IJobStorage.cs), called from `ExecuteJobAsync` |
| Activation | Resolves the job class from DI and invokes the method | [JobActivator.cs](src/BackgroundJobs.Core/JobActivator.cs) |
| Worker loop | Polls the store, claims a batch, runs jobs under concurrency limits | `DispatchDueJobsAsync` in [BackgroundJobServerHostedService.cs](src/BackgroundJobs.Core/BackgroundJobServerHostedService.cs) |
| Recurring job | A cron definition that creates a job each time it is due | [RecurringJobManager.cs](src/BackgroundJobs.Core/RecurringJobManager.cs), `ProcessRecurringJobsAsync` |
| Wiring | `AddBackgroundJobs` and the storage extension methods | [ServiceCollectionExtensions.cs](src/BackgroundJobs.Core/ServiceCollectionExtensions.cs) |

**Guarantees and limits**

- While a lease is live, no other worker can claim its job. A running job renews its lease every third of `LeaseDuration` (default 5 minutes).
- Execution is **at-least-once**. If a worker stalls past its lease, another worker may run the job while the first is still running, and the first worker's final status write can overwrite the second's. Make job bodies idempotent.
- A re-claim does not count as a failed attempt, so a job that kills its worker on every run is re-run without limit. There is no poison-job limit yet.

## Quick start — clone and run

```bash
git clone https://github.com/almas-codes/background-jobs
cd background-jobs/samples/BackgroundJobs.Sample.WebApi
dotnet run
```

Open **http://localhost:5180/jobs** — live dashboard, auto-refreshing every 2 seconds.

Then try:

```bash
# Queue a welcome email with a 5-second delay (idempotent)
curl -X POST http://localhost:5180/users/alice/welcome-email

# High-priority instant email
curl -X POST http://localhost:5180/users/alice/instant-email

# Schedule a daily report at 06:00 UTC
curl -X POST http://localhost:5180/reports/daily

# Watch retry → dead-letter in action
curl -X POST http://localhost:5180/demo/failing-job
```

## Setup in your own app

```csharp
// Program.cs
builder.Services.AddBackgroundJobs(jobs =>
{
    jobs.UseInMemoryStorage(); // or .UsePostgreSql("...")

    jobs.Configure(options =>
    {
        options.WorkerCount   = 8;
        options.Queues        = ["default", "emails", "critical"];
        options.QueueConcurrencyLimits["critical"] = 2;
    });
});

// Dashboard (optional)
app.MapBackgroundJobsDashboard("/jobs");
```

## How to add a new job

A job is a plain C# class with an `async Task` method. No base class. No interface. No attributes.

**Step 1 — create the class:**

```csharp
public sealed class ResizeImageJob(ILogger<ResizeImageJob> logger, IImageService images)
{
    public async Task ExecuteAsync(string imageId, int width, CancellationToken cancellationToken)
    {
        logger.LogInformation("Resizing {ImageId}...", imageId);
        await images.ResizeAsync(imageId, width, cancellationToken);
    }
}
```

**Step 2 — register it:**

```csharp
builder.Services.AddScoped<ResizeImageJob>();
builder.Services.AddScoped<IImageService, ImageService>();
```

**Step 3 — enqueue from anywhere:**

```csharp
// Fire-and-forget
jobs.Enqueue<ResizeImageJob>(x => x.ExecuteAsync(imageId, 800, CancellationToken.None));

// Delayed
jobs.Enqueue<ResizeImageJob>(
    x => x.ExecuteAsync(imageId, 800, CancellationToken.None),
    delay: TimeSpan.FromSeconds(10));

// Scheduled to a precise timestamp
await jobs.EnqueueAsync<ResizeImageJob>(
    x => x.ExecuteAsync(imageId, 800, CancellationToken.None),
    enqueueAt: DateTimeOffset.UtcNow.AddHours(2));

// With priority + idempotency key
jobs.Enqueue<ResizeImageJob>(
    x => x.ExecuteAsync(imageId, 800, CancellationToken.None),
    priority: JobPriority.High,
    idempotencyKey: $"resize-{imageId}");
```

**Step 4 — recurring jobs (optional):**

```csharp
// Register once at startup — updates automatically if cron changes
recurring.AddOrUpdate<ResizeImageJob>(
    "nightly-cleanup",
    x => x.ExecuteAsync("all", 150, CancellationToken.None),
    cronExpression: "0 2 * * *",  // every night at 02:00 UTC
    timeZoneId: "UTC");
```

## Switching to PostgreSQL

```bash
# 1. Run the schema (once)
psql "$CONNECTION_STRING" -f src/BackgroundJobs.Storage.PostgreSQL/schema.sql
```

```csharp
// 2. One-line swap in Program.cs
jobs.UsePostgreSql(builder.Configuration.GetConnectionString("Postgres")!);
```

The PostgreSQL provider uses `FOR UPDATE SKIP LOCKED`, so any number of instances can poll the same table without blocking each other. Two workers never hold the same live lease. Execution is at-least-once, as described in [Concepts](#concepts). `schema.sql` is idempotent, so re-running it is safe.

## Running the tests

```powershell
dotnet test BackgroundJobs.slnx
```

The PostgreSQL tests (category `PostgreSQL`) need an admin connection string. Without one, they return immediately, so they pass without testing anything. To run them, set the variable and each test creates and drops its own throwaway database:

```powershell
$env:BACKGROUNDJOBS_PG_ADMIN = "Host=localhost;Port=5432;Username=postgres;Password=<your-password>"
dotnet test BackgroundJobs.slnx
```

## Writing a custom storage provider

Implement `IJobStorage` from `BackgroundJobs.Abstractions`. There are 13 methods. Two constraints matter: `ClaimDueJobsAsync` **must** be atomic, and it must re-claim `Processing` jobs whose lease has expired. `RenewLeaseAsync` must refuse renewal when the caller no longer owns the job. Everything else — retry logic, worker concurrency, dashboard, DI — stays untouched.

```csharp
public static BackgroundJobsBuilder UseRedis(this BackgroundJobsBuilder builder, string connectionString)
{
    builder.Services.AddSingleton<IJobStorage>(new RedisJobStorage(connectionString));
    return builder;
}
```

## OpenTelemetry

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource(JobDiagnostics.SourceName))
    .WithMetrics(m => m.AddMeter(JobDiagnostics.SourceName));
```

Metrics: `background_jobs.enqueued`, `.succeeded`, `.failed`, `.dead_lettered`, `.duration_ms`.

## Production checklist

- **Crash recovery** — jobs orphaned by a crashed worker are re-claimed once their lease expires (default 5 minutes). Tune `LeaseDuration` to your longest safe gap between renewals.
- **Shutdown** — the worker does not wait for running jobs. They receive a cancelled token and count as a failed attempt, so they retry later. Make long jobs observe `CancellationToken` and finish quickly.
- **Dashboard security** — add `.RequireAuthorization()` to the dashboard group in production.
- **Dead-letter alerting** — alert on the `background_jobs.dead_lettered` metric in Grafana.
- **Health check** — call `IJobStorage.GetStatsAsync()` inside a standard `IHealthCheck`.

---

*Built by Almas Khan.*