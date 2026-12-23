using System.Data;
using MySqlConnector;

namespace DbRelay.MySql.Internal;

/// <summary>Creates, opens and disposes the connections DbRelay owns, and runs its statements and short transactions on them.</summary>
internal sealed class MySqlConnectionSource
{
    /// <summary>ER_LOCK_DEADLOCK: the server chose this statement's transaction as a deadlock victim and rolled it back.</summary>
    internal const int DeadlockErrorNumber = 1213;

    /// <summary>ER_LOCK_WAIT_TIMEOUT.</summary>
    internal const int LockWaitTimeoutErrorNumber = 1205;

    /// <summary>ER_CHECKREAD, "Record has changed since last read": MariaDB 11.8+ with innodb_snapshot_isolation (MY-11).</summary>
    internal const int RecordChangedErrorNumber = 1020;

    /// <summary>
    /// ER_CANT_CHANGE_TX_CHARACTERISTICS: <c>SET TRANSACTION</c> while a transaction is in progress. Both engines raise it, however
    /// the transaction was begun (<c>BeginTransaction</c>, <c>START TRANSACTION</c> in SQL, or a statement with autocommit off).
    /// </summary>
    internal const int TransactionInProgressErrorNumber = 1568;

    private const int MaxAttempts = 3;

    /// <summary>
    /// Error 1020 is retried more often than deadlocks: under MariaDB 11.8 snapshot isolation, a claim or cleanup statement can
    /// hit it repeatedly while other transactions keep committing changes to the rows it reads (for example concurrent enqueues
    /// and idle-key cleanup). A caller must not see the error when a later attempt would succeed.
    /// </summary>
    private const int MaxRecordChangedAttempts = 10;

    private readonly Func<MySqlConnection> _factory;
    private long _deadlockRetries;
    private int _readCommittedState; // 0 unknown, 1 allowed, 2 statement-based binary log (MY-05)
    private string? _database;

    public MySqlConnectionSource(Func<MySqlConnection> factory, int commandTimeoutSeconds)
    {
        _factory = factory;
        CommandTimeoutSeconds = commandTimeoutSeconds;
    }

    public int CommandTimeoutSeconds { get; }

    /// <summary>How many times an operation hit error 1213, 1205 or 1020 and was retried (diagnostics and tests).</summary>
    internal long DeadlockRetries => Interlocked.Read(ref _deadlockRetries);

    public async Task<MySqlConnection> OpenAsync(CancellationToken cancellationToken)
    {
        var connection = _factory()
            ?? throw new InvalidOperationException("The DbRelay MySQL connection factory returned null. It must return a new, unopened MySqlConnection.");

        if (connection.State != ConnectionState.Closed)
        {
            // Not disposed: an already-open connection is not ours to dispose.
            throw new InvalidOperationException(
                "The DbRelay MySQL connection factory returned a connection that is not closed. It must return a new, unopened MySqlConnection; DbRelay opens and disposes it.");
        }

        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        _database ??= connection.Database;
        return connection;
    }

    /// <summary>The current database of DbRelay's own connections, which is where an unqualified outbox table lives (MY-07).</summary>
    public async Task<string> GetDatabaseAsync(CancellationToken cancellationToken)
    {
        if (_database is null)
        {
            var connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await connection.DisposeAsync().ConfigureAwait(false);
        }

        return _database ?? string.Empty;
    }

    public MySqlCommand CreateCommand(MySqlConnection connection, string commandText, MySqlTransaction? transaction = null)
    {
#pragma warning disable CA2100 // Command text is built only from validated, quoted identifiers; all values are parameters.
        return new MySqlCommand(commandText, connection, transaction)
        {
            CommandType = CommandType.Text,
            CommandTimeout = CommandTimeoutSeconds,
        };
#pragma warning restore CA2100
    }

    /// <summary>
    /// Runs <paramref name="operation"/> on a new provider-owned connection, as autocommitted statements. Retried on 1213 and 1205:
    /// every operation passed here is one statement, which the server has rolled back.
    /// </summary>
    public Task<T> ExecuteAsync<T>(Func<MySqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken) =>
        RunAsync(operation, inTransaction: false, cancellationToken);

    /// <summary>
    /// ADR 0007: begins DbRelay's own transaction on a caller's connection to which no transaction was passed, so that a keyed
    /// insert's key lock and rows commit together. Begun with SQL, as DbRelay's other transactions are (MY-04), so the session's
    /// isolation level is unchanged afterwards.
    /// </summary>
    /// <remarks>
    /// The connection must not already be in a transaction, because <c>START TRANSACTION</c> would commit it implicitly
    /// (invariant 1). MySqlConnector rejects the command when the connection has an active <see cref="MySqlTransaction"/>; a
    /// transaction begun in SQL, or with autocommit off, is caught by the server: <c>SET TRANSACTION</c> then fails with
    /// <see cref="TransactionInProgressErrorNumber"/>, and the server runs no further statement of the batch, so
    /// <c>START TRANSACTION</c> never runs. The command is not cancellable once sent, so it either fails before beginning anything or
    /// leaves exactly DbRelay's transaction open. With a statement-based binary log (MY-05), <c>SET TRANSACTION READ WRITE</c> is the
    /// guard instead, and the server's default isolation applies.
    /// </remarks>
    public async Task BeginOnCallerConnectionAsync(MySqlConnection connection, CancellationToken cancellationToken)
    {
        var characteristics = await ReadCommittedAllowedAsync(connection, cancellationToken).ConfigureAwait(false)
            ? "ISOLATION LEVEL READ COMMITTED"
            : "READ WRITE";
        await ExecuteAsync(connection, $"SET TRANSACTION {characteristics}; START TRANSACTION", CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits the transaction <see cref="BeginOnCallerConnectionAsync"/> began. Not cancellable (review KO-11): a cancellation
    /// while <c>COMMIT</c> is in flight could report a failure for rows that did commit, and the caller's retry would then enqueue
    /// them again with new IDs.
    /// </summary>
    public Task CommitAsync(MySqlConnection connection) =>
        ExecuteAsync(connection, "COMMIT", CancellationToken.None);

    /// <summary>Rolls back the transaction <see cref="BeginOnCallerConnectionAsync"/> began, if the connection still works.</summary>
    public Task RollbackAsync(MySqlConnection connection) => TryRollbackAsync(connection);

    private async Task ExecuteAsync(MySqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        var command = CreateCommand(connection, sql);
        await using (command.ConfigureAwait(false))
        {
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Rolls back DbRelay's own transaction after a failure, so a pooled connection is never returned with it open, even with
    /// <c>ConnectionReset=false</c>. A broken connection cannot be rolled back, but the server ends its transaction when it disconnects.
    /// </summary>
    private async Task TryRollbackAsync(MySqlConnection connection)
    {
        try
        {
            await ExecuteAsync(connection, "ROLLBACK", CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is MySqlException or InvalidOperationException)
        {
            // The connection is broken; it is disposed next and not reused.
        }
    }

    /// <summary>
    /// Runs <paramref name="operation"/> in a READ COMMITTED transaction on a new provider-owned connection and commits it. (When the
    /// binary log is statement-based, the session default instead; see <see cref="ReadCommittedAllowedAsync"/>.) MySQL's
    /// default, REPEATABLE READ, would take gap locks on the ranges DbRelay scans, which could block producers' inserts and
    /// deadlock with them. Retried on 1213, 1205 and 1020: the transaction is rolled back before the retry.
    /// Errors 1213 and 1205 get up to 3 attempts; error 1020 gets up to 10, because it can repeat under constant writes.
    /// </summary>
    /// <remarks>
    /// MY-04: the transaction is begun with SQL, not with MySqlConnector's <c>BeginTransaction</c>, which sets the isolation level for the
    /// whole session (<c>SET SESSION TRANSACTION ...</c>) and so would leave a pooled session at READ COMMITTED for the application.
    /// <c>SET TRANSACTION</c> applies to the next transaction only. The commands therefore carry no <see cref="MySqlTransaction"/>.
    /// </remarks>
    public Task<T> ExecuteInTransactionAsync<T>(
        Func<MySqlConnection, CancellationToken, Task<T>> operation, CancellationToken cancellationToken) =>
        RunAsync(operation, inTransaction: true, cancellationToken);

    private async Task<T> RunAsync<T>(
        Func<MySqlConnection, CancellationToken, Task<T>> operation, bool inTransaction, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            var connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using (connection.ConfigureAwait(false))
            {
                try
                {
                    if (!inTransaction)
                    {
                        return await operation(connection, cancellationToken).ConfigureAwait(false);
                    }

                    var begin = await ReadCommittedAllowedAsync(connection, cancellationToken).ConfigureAwait(false)
                        ? "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; START TRANSACTION"
                        : "START TRANSACTION";
                    await ExecuteAsync(connection, begin, cancellationToken).ConfigureAwait(false);
                    try
                    {
                        var result = await operation(connection, cancellationToken).ConfigureAwait(false);
                        await ExecuteAsync(connection, "COMMIT", cancellationToken).ConfigureAwait(false);
                        return result;
                    }
                    catch
                    {
                        await TryRollbackAsync(connection).ConfigureAwait(false);
                        throw;
                    }
                }
                catch (MySqlException ex) when (IsRetriable(ex) && attempt < MaxAttemptsFor(ex) && !cancellationToken.IsCancellationRequested)
                {
                    Interlocked.Increment(ref _deadlockRetries);
                }
                catch (MySqlException ex) when (cancellationToken.IsCancellationRequested)
                {
                    // Callers such as the dispatcher treat only OperationCanceledException as a normal shutdown.
                    throw new OperationCanceledException("The MySQL operation was cancelled.", ex, cancellationToken);
                }
            }

#pragma warning disable CA5394 // Jitter only; not security sensitive.
            await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(5, 50) * Math.Min(attempt, 5)), cancellationToken).ConfigureAwait(false);
#pragma warning restore CA5394
        }
    }

    private static int MaxAttemptsFor(MySqlException exception) =>
        exception.Number == RecordChangedErrorNumber ? MaxRecordChangedAttempts : MaxAttempts;

    private static bool IsRetriable(MySqlException exception) =>
        exception.Number is DeadlockErrorNumber or LockWaitTimeoutErrorNumber or RecordChangedErrorNumber;

    /// <summary>
    /// False when the binary log is on and statement-based (MY-05): InnoDB then rejects writes under READ COMMITTED (error 1665), so
    /// DbRelay keeps the session default and accepts its gap locks. Read once per connection source.
    /// </summary>
    private async Task<bool> ReadCommittedAllowedAsync(MySqlConnection connection, CancellationToken cancellationToken)
    {
        var state = Volatile.Read(ref _readCommittedState);
        if (state == 0)
        {
            var command = CreateCommand(connection, MySqlOutboxSql.BinlogSettings);
            await using (command.ConfigureAwait(false))
            {
                var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                    var logBin = Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
                    var format = reader.IsDBNull(1) ? string.Empty : reader.GetString(1);
                    var statementBased = logBin is "1" or "ON" && format.Equals("STATEMENT", StringComparison.OrdinalIgnoreCase);
                    state = statementBased ? 2 : 1;
                    Volatile.Write(ref _readCommittedState, state);
                }
            }
        }

        return state == 1;
    }
}
