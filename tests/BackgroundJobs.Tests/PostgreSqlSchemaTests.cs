using FluentAssertions;
using Xunit;

namespace BackgroundJobs.Tests;

/// <summary>
/// Checks that <c>schema.sql</c> applies cleanly, can be re-run, and creates the lease index.
/// Needs the <see cref="PostgreSqlTestDatabase.AdminVariable"/> environment variable; without it every test returns immediately.
/// </summary>
[Trait("Category", "PostgreSQL")]
public sealed class PostgreSqlSchemaTests : IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;

    /// <summary>Creates a fresh database (which applies the schema) when an admin connection string is set.</summary>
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

    /// <summary>Running the schema a second time must not fail.</summary>
    [Fact]
    public async Task SchemaScriptCanRunTwice()
    {
        if (_db is null) return;

        var act = () => _db.RunSchemaAsync();

        await act.Should().NotThrowAsync();
    }

    /// <summary>The partial index used for lease re-claim exists after the schema is applied.</summary>
    [Fact]
    public async Task SchemaCreatesLeaseIndex()
    {
        if (_db is null) return;

        var count = await _db.CountIndexAsync("idx_bg_jobs_lease");

        count.Should().Be(1);
    }
}
