using BackgroundJobs.Abstractions;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>
/// Runs the shared lease contract against a throwaway PostgreSQL database.
/// Needs the <see cref="PostgreSqlTestDatabase.AdminVariable"/> environment variable; without it every test returns immediately.
/// </summary>
[Trait("Category", "PostgreSQL")]
public sealed class PostgreSqlLeaseReclaimTests : LeaseReclaimContract, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;

    /// <inheritdoc />
    protected override IJobStorage? Store => _db?.Storage;

    /// <summary>Creates a fresh database per test when an admin connection string is set.</summary>
    public async Task InitializeAsync()
    {
        var admin = PostgreSqlTestDatabase.AdminConnectionString;
        if (admin is not null)
            _db = await PostgreSqlTestDatabase.CreateAsync(admin);
    }

    /// <summary>Drops the throwaway database.</summary>
    public async Task DisposeAsync()
    {
        if (_db is not null) await _db.DisposeAsync();
    }
}
