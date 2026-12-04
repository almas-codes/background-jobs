using BackgroundJobs.Abstractions;
using BackgroundJobs.Storage.PostgreSql;
using Npgsql;

namespace BackgroundJobs.Tests;

/// <summary>
/// A throwaway PostgreSQL database for one test. It is created from the admin connection string
/// in <see cref="AdminVariable"/>, loaded with the real <c>schema.sql</c>, and dropped on dispose.
/// </summary>
public sealed class PostgreSqlTestDatabase : IAsyncDisposable
{
    /// <summary>Environment variable holding an admin connection string, e.g. <c>Host=localhost;Username=postgres;Password=...</c>.</summary>
    public const string AdminVariable = "BACKGROUNDJOBS_PG_ADMIN";

    private readonly string _adminConnectionString;
    private readonly string _name;
    private readonly NpgsqlDataSource _dataSource;

    private PostgreSqlTestDatabase(string adminConnectionString, string name, string connectionString)
    {
        _adminConnectionString = adminConnectionString;
        _name = name;
        _dataSource = NpgsqlDataSource.Create(connectionString);
        Storage = new PostgreSqlJobStorage(_dataSource);
    }

    /// <summary>The storage provider bound to this database.</summary>
    public IJobStorage Storage { get; }

    /// <summary>The admin connection string from <see cref="AdminVariable"/>, or <c>null</c> when it is not set.</summary>
    public static string? AdminConnectionString => Environment.GetEnvironmentVariable(AdminVariable);

    /// <summary>Creates a fresh database and applies <c>schema.sql</c> to it.</summary>
    public static async Task<PostgreSqlTestDatabase> CreateAsync(string adminConnectionString)
    {
        var name = $"bgjobs_test_{Guid.NewGuid():N}";
        await using (var admin = new NpgsqlConnection(adminConnectionString))
        {
            await admin.OpenAsync();
            await using var create = new NpgsqlCommand($"CREATE DATABASE {name}", admin);
            await create.ExecuteNonQueryAsync();
        }

        var connectionString = new NpgsqlConnectionStringBuilder(adminConnectionString) { Database = name }.ConnectionString;
        var db = new PostgreSqlTestDatabase(adminConnectionString, name, connectionString);
        await db.RunSchemaAsync();
        return db;
    }

    /// <summary>Runs <c>schema.sql</c> against this database. The script is idempotent, so it may run again.</summary>
    public async Task RunSchemaAsync()
    {
        var sql = await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "schema.sql"));
        await using var cmd = _dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Counts indexes with the given name in this database.</summary>
    public async Task<long> CountIndexAsync(string indexName)
    {
        await using var cmd = _dataSource.CreateCommand("SELECT COUNT(*) FROM pg_indexes WHERE indexname = @name");
        cmd.Parameters.AddWithValue("name", indexName);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    /// <summary>Closes the pool and drops the database.</summary>
    public async ValueTask DisposeAsync()
    {
        await _dataSource.DisposeAsync();
        await using var admin = new NpgsqlConnection(_adminConnectionString);
        await admin.OpenAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {_name} WITH (FORCE)", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
