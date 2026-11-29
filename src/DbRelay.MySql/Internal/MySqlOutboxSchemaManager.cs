using System.Globalization;
using MySqlConnector;

namespace DbRelay.MySql.Internal;

/// <summary>
/// Creates the MySQL / MariaDB outbox objects on a DbRelay-owned connection: <c>CREATE TABLE IF NOT EXISTS</c> with the indexes
/// inline, the guarded version 1 to 2 steps (ADR 0007), and <c>INSERT IGNORE</c>. DDL commits implicitly, so this never runs on a
/// caller's connection. Instances that start together are safe: the server serializes DDL on a table with its metadata lock, and a
/// step that another instance completed first is skipped.
/// </summary>
internal sealed class MySqlOutboxSchemaManager : IOutboxSchemaManager
{
    /// <summary>ER_DUP_FIELDNAME: another instance added the column between this instance's check and its ALTER TABLE.</summary>
    private const int DuplicateColumnErrorNumber = 1060;

    /// <summary>ER_DUP_KEYNAME: another instance added the index between this instance's check and its ALTER TABLE.</summary>
    private const int DuplicateIndexErrorNumber = 1061;

    private readonly MySqlConnectionSource _connections;
    private readonly MySqlOutboxSql _sql;

    public MySqlOutboxSchemaManager(MySqlConnectionSource connections, MySqlOutboxSql sql)
    {
        _connections = connections;
        _sql = sql;
    }

    /// <summary>
    /// The whole script. Its version 1 to 2 steps keep their statement in a user variable, so a tool that runs it through
    /// MySqlConnector or Connector/NET needs <c>AllowUserVariables=true</c>.
    /// </summary>
    public string GetCreateScript() => _sql.CreateScript;

    /// <summary>
    /// Runs the create script, then checks the table's shape (MY-08): <c>CREATE TABLE IF NOT EXISTS</c> accepts an existing table of
    /// any shape, so a table left by something else fails here, with an explanation, instead of at the first claim. The version 1
    /// to 2 steps are the script's own: each checks information_schema and adds its column or index only when it is missing. They
    /// run only on a table that has the version 1 shape, so a table created by something else is never altered.
    /// </summary>
    public Task EnsureCreatedAsync(CancellationToken cancellationToken = default) =>
        _connections.ExecuteAsync(
            async (connection, ct) =>
            {
                await ExecuteAsync(connection, _sql.CreateScriptBeforeUpgrade, ct).ConfigureAwait(false);
                await VerifyVersion1ShapeAsync(connection, ct).ConfigureAwait(false);
                foreach (var step in _sql.UpgradeSteps)
                {
                    if (await ExistsAsync(connection, step.ExistsQuery, ct).ConfigureAwait(false))
                    {
                        continue;
                    }

                    try
                    {
                        await ExecuteAsync(connection, step.Statement, ct).ConfigureAwait(false);
                    }
                    catch (MySqlException exception) when (exception.Number is DuplicateColumnErrorNumber or DuplicateIndexErrorNumber)
                    {
                        // Another instance upgrading at the same time added it first.
                    }
                }

                await ExecuteAsync(connection, _sql.CreateScriptAfterUpgrade, ct).ConfigureAwait(false);
                await VerifyShapeAsync(_connections, connection, _sql, ct).ConfigureAwait(false);
                return true;
            },
            cancellationToken);

    /// <summary>
    /// Throws unless the outbox table answers and has the four indexes and every column the provider's statements use, and the key
    /// table its columns and indexes. Used by <see cref="EnsureCreatedAsync"/> and the health check.
    /// </summary>
    internal static async Task VerifyShapeAsync(MySqlConnectionSource connections, MySqlConnection connection, MySqlOutboxSql sql, CancellationToken cancellationToken)
    {
        var command = connections.CreateCommand(connection, sql.HealthCheck);
        await using (command.ConfigureAwait(false))
        {
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                var indexes = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
                var columns = Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
                var keyColumns = Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture);
                var keyIndexes = Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture);
                if (indexes < 4 || columns < MySqlOutboxSql.RequiredColumns.Length || keyColumns < MySqlOutboxSql.KeyTableColumns.Length || keyIndexes < 2)
                {
                    throw new InvalidOperationException(
                        $"The outbox table {sql.Table} does not have the shape DbRelay needs: {indexes} of its 4 indexes ({sql.ClaimIndexName}, {sql.CleanupIndexName}, " +
                        $"{sql.DeadIndexName}, {sql.OrderingIndexName}) and {columns} of its {MySqlOutboxSql.RequiredColumns.Length} columns were found, and its key table " +
                        $"{sql.Keys} has {keyColumns} of its {MySqlOutboxSql.KeyTableColumns.Length} columns and {keyIndexes} of its 2 indexes (PRIMARY, {sql.KeysIdleIndexName}). " +
                        "A table may be missing (run EnsureCreatedAsync), have been created by something else or altered (rename it aside and run EnsureCreatedAsync, or " +
                        "compare it with GetCreateScript()), or be one this connection's user has no rights on: information_schema shows only what the user may access.");
                }
            }
        }
    }

    /// <summary>The version 1 to 2 steps alter only a table that already has the version 1 indexes and columns.</summary>
    private async Task VerifyVersion1ShapeAsync(MySqlConnection connection, CancellationToken cancellationToken)
    {
        var command = _connections.CreateCommand(connection, _sql.Version1Check);
        await using (command.ConfigureAwait(false))
        {
            var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                var indexes = Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture);
                var columns = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
                if (indexes < 3 || columns < MySqlOutboxSql.Version1Columns.Length)
                {
                    throw new InvalidOperationException(
                        $"The outbox table {_sql.Table} does not have the shape DbRelay needs, so it was not upgraded: {indexes} of its 3 version 1 indexes " +
                        $"({_sql.ClaimIndexName}, {_sql.CleanupIndexName}, {_sql.DeadIndexName}) and {columns} of its {MySqlOutboxSql.Version1Columns.Length} version 1 " +
                        "columns were found. It may have been created by something else or altered. Rename it aside and run EnsureCreatedAsync, or compare it with GetCreateScript().");
                }
            }
        }
    }

    private async Task<bool> ExistsAsync(MySqlConnection connection, string query, CancellationToken cancellationToken)
    {
        var command = _connections.CreateCommand(connection, query);
        await using (command.ConfigureAwait(false))
        {
            return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture) != 0;
        }
    }

    private async Task ExecuteAsync(MySqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        var command = _connections.CreateCommand(connection, sql);
        await using (command.ConfigureAwait(false))
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
