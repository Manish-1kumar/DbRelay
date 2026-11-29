using Dapper;

namespace DbRelay.MySql.Tests;

internal static class MySqlTestHelpers
{
    public static string NewSchemaName() => DbRelay.Testing.TestSchemaNames.New("p");

    public static string Quote(string name) => "`" + name + "`";

    /// <summary>The value DbRelay stores for a GUID: <c>UNHEX</c> of its 32 hex digits.</summary>
    public static string Hex(Guid id) => id.ToString("N");

    /// <summary>Creates the test database. DbRelay itself never creates databases.</summary>
    public static async Task CreateSchemaAsync(MySqlFixture fixture, string schema)
    {
        await using var connection = await fixture.OpenAsync();
        await connection.ExecuteAsync($"CREATE DATABASE {Quote(schema)} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin");
    }

    public static async Task DropSchemaAsync(MySqlFixture fixture, string schema)
    {
        await using var connection = await fixture.OpenAsync();
        await connection.ExecuteAsync($"DROP DATABASE IF EXISTS {Quote(schema)}");
    }

    public static async Task<DateTimeOffset> GetDatabaseNowAsync(MySqlFixture fixture)
    {
        await using var connection = await fixture.OpenAsync();
        var now = await connection.ExecuteScalarAsync<DateTime>("SELECT UTC_TIMESTAMP(6)");
        return new DateTimeOffset(DateTime.SpecifyKind(now, DateTimeKind.Utc), TimeSpan.Zero);
    }

    /// <summary>The session's isolation level, for example <c>REPEATABLE-READ</c>.</summary>
    public static async Task<string> IsolationAsync(MySqlConnector.MySqlConnection connection)
    {
        try
        {
            return await connection.ExecuteScalarAsync<string>("SELECT @@session.transaction_isolation") ?? string.Empty;
        }
        catch (MySqlConnector.MySqlException)
        {
            return await connection.ExecuteScalarAsync<string>("SELECT @@session.tx_isolation") ?? string.Empty; // MariaDB before 11.1
        }
    }

    /// <summary>
    /// Whether the session has a transaction in progress. MySQL and MariaDB refuse to change the next transaction's characteristics
    /// while one is open (error 1568). It looks only at this session; information_schema.INNODB_TRX is server-wide and flaky under
    /// parallel tests. The probe leaves the next transaction's isolation level at READ COMMITTED.
    /// </summary>
    public static async Task<bool> InTransactionAsync(MySqlConnector.MySqlConnection connection)
    {
        try
        {
            await connection.ExecuteAsync("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
            return false;
        }
        catch (MySqlConnector.MySqlException exception) when (exception.Number == 1568)
        {
            return true;
        }
    }
}
