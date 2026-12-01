using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using DbRelay.Storage;

namespace DbRelay.MySql.Internal;

/// <summary>
/// The SQL text of the MySQL / MariaDB provider, built once from validated identifiers quoted with backticks. Every value is an
/// <c>@name</c> parameter. GUIDs are written with <c>UNHEX(@hex)</c> and read with <c>HEX(...)</c>, so the stored bytes never depend
/// on the caller's <c>GuidFormat</c> connection option. All times come from the database clock (<c>UTC_TIMESTAMP(6)</c>).
/// </summary>
internal sealed partial class MySqlOutboxSql
{
    internal const string ScriptResourceName = "DbRelay.MySql.Scripts.001_create_outbox.sql";

    /// <summary>The version table shared by every outbox table in a database. A prefixed name, because it shares the application's database.</summary>
    internal const string VersionTableName = "dbrelay_schema_version";

    /// <summary>The schema version this provider creates and requires (ADR 0007).</summary>
    internal const int SchemaVersion = 2;

    /// <summary>Hexadecimal characters per GUID (16 bytes), as passed to <c>UNHEX</c> and returned by <c>HEX</c>.</summary>
    internal const int HexPerId = 32;

    /// <summary>Upper bound for rows deleted or requeued by one statement.</summary>
    internal const int MaxRowsPerBulkStatement = 1000;

    /// <summary>
    /// Upper bound for key rows deleted by one statement. Lower than <see cref="MaxRowsPerBulkStatement"/> because the keys are sent
    /// back in the statement (up to 256 characters each), which keeps it far below the smallest usual <c>max_allowed_packet</c>.
    /// </summary>
    internal const int MaxKeysPerDelete = 256;

    internal const string Now = "UTC_TIMESTAMP(6)";

    /// <summary>Insert statements up to this many rows are cached by row count (MY-03).</summary>
    internal const int MaxCachedInsertRows = 64;

    /// <summary>Reads the server's packet limit (MY-02).</summary>
    internal const string MaxAllowedPacket = "SELECT @@max_allowed_packet";

    /// <summary>
    /// Reads whether the binary log is statement-based (MY-05): with binlog_format = STATEMENT, InnoDB rejects writes under READ
    /// COMMITTED (error 1665), so DbRelay then keeps the session default for its own transactions.
    /// </summary>
    internal const string BinlogSettings = "SELECT @@log_bin, @@binlog_format";

    /// <summary>The marker lines around the guarded version 1 to 2 steps of the create script.</summary>
    private const string UpgradeBegin = "-- dbrelay:upgrade-begin";

    private const string UpgradeEnd = "-- dbrelay:upgrade-end";

    private const string UpgradeStepStart = "SET @dbrelay_ddl = IF(";

    private const int MaxIdentifierLength = 64;

    /// <summary>Columns read into an <c>OutboxMessageDetails</c>, in ordinal order (see <c>MySqlOutboxStore.ReadDetails</c>).</summary>
    internal static readonly string[] DetailColumns =
    [
        "HEX(id)", "message_type", "destination", "payload", "content_type", "headers", "correlation_id", "causation_id", "status",
        "attempt_count", "created_at", "scheduled_at", "available_at", "locked_by", "last_attempt_at", "delivered_at",
        "dead_lettered_at", "last_error", "ordering_key", "ordering_seq",
    ];

    /// <summary>The version 1 columns. The version 1 to 2 upgrade runs only on a table that has all of them (and its three indexes).</summary>
    internal static readonly string[] Version1Columns =
    [
        "id", "message_type", "destination", "payload", "payload_size", "content_type", "headers", "correlation_id", "causation_id",
        "status", "attempt_count", "created_at", "scheduled_at", "available_at", "lock_token", "locked_by", "last_attempt_at",
        "delivered_at", "dead_lettered_at", "last_error", "claim_at", "cleanup_at", "dead_at",
    ];

    /// <summary>Columns the provider's statements need; the health check and EnsureCreatedAsync verify they exist (MY-08).</summary>
    internal static readonly string[] RequiredColumns = [.. Version1Columns, "ordering_key", "ordering_seq", "head_key"];

    /// <summary>The columns of the key table (ADR 0007).</summary>
    internal static readonly string[] KeyTableColumns = ["ordering_key", "last_seq", "updated_at"];

    /// <summary>IN lists are built in buckets of these sizes, padded by repeating the last value, so few statement texts exist.</summary>
    internal static readonly int[] Buckets = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, OutboxLimits.MaxClaimBatchSize];

    private readonly ConcurrentDictionary<int, string> _inserts = new();
    private readonly ConcurrentDictionary<int, string> _keyedInserts = new();
    private readonly ConcurrentDictionary<(int Bucket, int Keyed), string> _claimUpdates = new();
    private readonly ConcurrentDictionary<int, string> _claimedRows = new();
    private readonly ConcurrentDictionary<int, string> _lockForBatch = new();
    private readonly ConcurrentDictionary<(int Bucket, bool Delivered), string> _batchUpdates = new();
    private readonly ConcurrentDictionary<int, string> _deleteKeys = new();
    private readonly string _columns;

    public MySqlOutboxSql(string? schema, string tableName)
    {
        Schema = schema;
        TableName = tableName;
        Table = Qualify(tableName);
        VersionTable = Qualify(VersionTableName);
        ClaimIndexName = BoundedName("ix_", tableName, "_claim");
        CleanupIndexName = BoundedName("ix_", tableName, "_cleanup");
        DeadIndexName = BoundedName("ix_", tableName, "_dead");
        OrderingIndexName = BoundedName("ix_", tableName, "_ordering");
        KeysTableName = BoundedName(string.Empty, tableName, "_keys");
        KeysIdleIndexName = BoundedName("ix_", tableName, "_keys_idle");
        Keys = Qualify(KeysTableName);

        _columns = string.Join(", ", DetailColumns);
        var table = Table;
        var keys = Keys;
        var database = Schema is null ? "DATABASE()" : "'" + Schema + "'";
        var ordering = Quote(OrderingIndexName);

        CreateScript = LoadScript()
            .Replace("{{table}}", table, StringComparison.Ordinal)
            .Replace("{{table_name}}", tableName, StringComparison.Ordinal)
            .Replace("{{keys}}", keys, StringComparison.Ordinal)
            .Replace("{{version_table}}", VersionTable, StringComparison.Ordinal)
            .Replace("{{database}}", database, StringComparison.Ordinal)
            .Replace("{{ix_claim}}", ClaimIndexName, StringComparison.Ordinal)
            .Replace("{{ix_cleanup}}", CleanupIndexName, StringComparison.Ordinal)
            .Replace("{{ix_dead}}", DeadIndexName, StringComparison.Ordinal)
            .Replace("{{ix_ordering}}", OrderingIndexName, StringComparison.Ordinal)
            .Replace("{{ix_keys_idle}}", KeysIdleIndexName, StringComparison.Ordinal);
        (CreateScriptBeforeUpgrade, UpgradeSteps, CreateScriptAfterUpgrade) = SplitScript(CreateScript);

        // Step 1 of a claim (ADR 0006), inside a READ COMMITTED transaction: lock up to @batch_size due rows in claim order, skipping
        // rows another claimer holds. payload_size is stored at insert, so the ADR 0004 budget needs no payload read (MY-01).
        // FORCE INDEX keeps the claim an index range scan in claim_at order (MY-12): a sort would lock every due row for the whole
        // claim. A missing index makes the claim fail loudly, as on SQL Server, and the health check reports it (MY-08).
        // ADR 0007 head check: a keyed row is claimable only if no row of its key with a lower sequence is Pending or Processing.
        // A locking clause does not lock the tables of a nested subquery on either engine, so the NOT EXISTS is a plain consistent
        // read of committed rows, unaffected by SKIP LOCKED: an earlier row that another transaction holds still blocks its key.
        // A row that fails the check is not returned, and READ COMMITTED releases its lock at once. head_key is NULL outside status
        // 0 and 1, so the probe reads only the key's Pending and Processing rows, on the ordering index. Rows without a key skip
        // the probe. The step also returns each row's key and sequence for the re-check in step 2 (see GetClaimUpdate).
        ClaimCandidates =
            $"SELECT HEX(c.id), c.payload_size, c.ordering_key, c.ordering_seq FROM {table} AS c FORCE INDEX ({Quote(ClaimIndexName)}) " +
            $"WHERE c.claim_at <= {Now} AND (c.ordering_key IS NULL OR NOT EXISTS (" +
            $"SELECT 1 FROM {table} AS e FORCE INDEX ({ordering}) WHERE e.head_key = c.ordering_key AND e.ordering_seq < c.ordering_seq)) " +
            "ORDER BY c.claim_at LIMIT @batch_size FOR UPDATE SKIP LOCKED";

        MarkDelivered =
            $"UPDATE {table} SET status = 2, delivered_at = {Now}, lock_token = NULL WHERE id = UNHEX(@id) AND lock_token = UNHEX(@lock_token)";

        ScheduleRetry =
            $"UPDATE {table} SET status = 0, available_at = DATE_ADD({Now}, INTERVAL @delay_us MICROSECOND), last_error = @error, " +
            "lock_token = NULL WHERE id = UNHEX(@id) AND lock_token = UNHEX(@lock_token)";

        MarkDeadLettered =
            $"UPDATE {table} SET status = 3, dead_lettered_at = {Now}, last_error = @error, lock_token = NULL " +
            "WHERE id = UNHEX(@id) AND lock_token = UNHEX(@lock_token)";

        Release =
            $"UPDATE {table} SET status = 0, available_at = {Now}, attempt_count = GREATEST(attempt_count - 1, 0), " +
            "lock_token = NULL, locked_by = NULL WHERE id = UNHEX(@id) AND lock_token = UNHEX(@lock_token)";

        DeleteDelivered =
            $"DELETE FROM {table} WHERE cleanup_at < DATE_SUB({Now}, INTERVAL @older_than_us MICROSECOND) ORDER BY cleanup_at LIMIT @max_count";

        // ADR 0007 key cleanup, step 1 of 2 in a READ COMMITTED transaction: lock up to @max_count idle keys with no Pending or
        // Processing message, oldest first. SKIP LOCKED passes over keys an enqueuing transaction holds. The NOT EXISTS is a consistent
        // read (as in ClaimCandidates), so it can miss a message committed after its snapshot but before the key row was locked
        // (review KO-01). Step 2 (GetDeleteKeys) therefore deletes only the locked rows that are still idle. Neither statement reads
        // the table it deletes from (error 1093 cannot occur), and DELETE needs no SKIP LOCKED.
        SelectIdleKeys =
            $"SELECT k.ordering_key FROM {keys} AS k FORCE INDEX ({Quote(KeysIdleIndexName)}) " +
            $"WHERE k.updated_at < DATE_SUB({Now}, INTERVAL @older_than_us MICROSECOND) AND NOT EXISTS (" +
            $"SELECT 1 FROM {table} AS m FORCE INDEX ({ordering}) WHERE m.head_key = k.ordering_key) " +
            "ORDER BY k.updated_at LIMIT @max_count FOR UPDATE SKIP LOCKED";

        SelectById = $"SELECT {_columns} FROM {table} WHERE id = UNHEX(@id)";

        // Each count reads only its index: claim (claim_at, status), cleanup (cleanup_at), dead (dead_at).
        Statistics =
            $"""
            SELECT
                (SELECT COUNT(*) FROM {table} WHERE claim_at IS NOT NULL AND status = 0),
                (SELECT COUNT(*) FROM {table} WHERE claim_at IS NOT NULL AND status = 1),
                (SELECT COUNT(*) FROM {table} WHERE cleanup_at IS NOT NULL),
                (SELECT COUNT(*) FROM {table} WHERE dead_at IS NOT NULL),
                (SELECT TIMESTAMPDIFF(MICROSECOND, MIN(claim_at), {Now}) FROM {table} WHERE claim_at <= {Now})
            """;

        // ADR 0008: due messages per destination, oldest first, through claim_at (the generated claim column).
        DestinationBacklog =
            $"SELECT destination, COUNT(*), TIMESTAMPDIFF(MICROSECOND, MIN(claim_at), {Now}) FROM {table} " +
            $"WHERE claim_at <= {Now} GROUP BY destination ORDER BY MIN(claim_at) LIMIT @max_destinations";

        Requeue =
            $"UPDATE {table} SET status = 0, available_at = {Now}, attempt_count = 0, dead_lettered_at = NULL, lock_token = NULL " +
            "WHERE id = UNHEX(@id) AND status = 3";

        RequeueDeadLettered = RequeueMany(table, filterByType: false);
        RequeueDeadLetteredOfType = RequeueMany(table, filterByType: true);

        // MY-08: the table must answer and have the shape this provider needs: its four indexes and the columns its statements use,
        // and the key table its columns and two indexes. CREATE TABLE IF NOT EXISTS accepts an existing table of any shape, so
        // EnsureCreatedAsync runs the same check afterwards. The key table is checked through information_schema only, so a missing
        // one is reported as a wrong shape rather than as an SQL error.
        HealthCheck =
            $"""
            SELECT (SELECT 1 FROM {table} LIMIT 1),
                   {CountIndexes(database, tableName, ClaimIndexName, CleanupIndexName, DeadIndexName, OrderingIndexName)},
                   {CountColumns(database, tableName, RequiredColumns)},
                   {CountColumns(database, KeysTableName, KeyTableColumns)},
                   {CountIndexes(database, KeysTableName, "PRIMARY", KeysIdleIndexName)}
            """;

        // Before the version 1 to 2 steps: they run only on a table that has the version 1 shape, so EnsureCreatedAsync never alters
        // a table that something else created.
        Version1Check =
            $"""
            SELECT {CountIndexes(database, tableName, ClaimIndexName, CleanupIndexName, DeadIndexName)},
                   {CountColumns(database, tableName, Version1Columns)}
            """;
    }

    public string? Schema { get; }

    public string TableName { get; }

    /// <summary>The quoted, optionally database-qualified outbox table.</summary>
    public string Table { get; }

    public string VersionTable { get; }

    public string ClaimIndexName { get; }

    public string CleanupIndexName { get; }

    public string DeadIndexName { get; }

    /// <summary>The index of the ADR 0007 head check, on <c>(head_key, ordering_seq)</c>.</summary>
    public string OrderingIndexName { get; }

    /// <summary>The key table's name: <c>&lt;table&gt;_keys</c>, at most 63 characters for a 58-character table name.</summary>
    public string KeysTableName { get; }

    /// <summary>The quoted, optionally database-qualified key table (ADR 0007).</summary>
    public string Keys { get; }

    public string KeysIdleIndexName { get; }

    /// <summary>The whole idempotent create script, as returned by <c>GetCreateScript()</c>.</summary>
    public string CreateScript { get; }

    /// <summary>The create script up to the version 1 to 2 steps: the outbox table. Uses no user variables.</summary>
    public string CreateScriptBeforeUpgrade { get; }

    /// <summary>The create script after the version 1 to 2 steps: the key table and the version rows. Uses no user variables.</summary>
    public string CreateScriptAfterUpgrade { get; }

    /// <summary>The guarded version 1 to 2 steps of the create script, which EnsureCreatedAsync runs itself.</summary>
    public IReadOnlyList<SchemaUpgradeStep> UpgradeSteps { get; }

    public string Version1Check { get; }

    public string ClaimCandidates { get; }

    public string MarkDelivered { get; }

    public string ScheduleRetry { get; }

    public string MarkDeadLettered { get; }

    public string Release { get; }

    public string DeleteDelivered { get; }

    public string SelectIdleKeys { get; }

    public string SelectById { get; }

    public string Statistics { get; }

    public string DestinationBacklog { get; }

    public string Requeue { get; }

    public string RequeueDeadLettered { get; }

    public string RequeueDeadLetteredOfType { get; }

    public string HealthCheck { get; }

    /// <summary>The smallest bucket of <see cref="Buckets"/> that holds <paramref name="count"/> values.</summary>
    internal static int BucketFor(int count) => Buckets.First(b => b >= count);

    /// <summary>
    /// One multi-row <c>INSERT</c> of <paramref name="rows"/> rows (1 to <see cref="OutboxLimits.MaxEnqueueBatchSize"/>, 10 parameters
    /// each), atomic on its own, with parameters <c>@id{i}</c> (32 hex digits), <c>@mt{i}</c>, <c>@de{i}</c>, <c>@pl{i}</c>,
    /// <c>@ct{i}</c>, <c>@hd{i}</c>, <c>@co{i}</c>, <c>@ca{i}</c>, <c>@da{i}</c> and <c>@dl{i}</c> (delay in microseconds).
    /// </summary>
    public string GetInsert(int rows)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(rows, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, OutboxLimits.MaxEnqueueBatchSize);
        // MY-03: only small statements are cached. Every row count up to 1,000 would hold about 259 MiB of text; a large insert is
        // rare, and building its text costs little next to sending its rows.
        return rows <= MaxCachedInsertRows
            ? _inserts.GetOrAdd(rows, static (count, sql) => sql.BuildInsert(count, keys: 0), this)
            : BuildInsert(rows, keys: 0);
    }

    /// <summary>
    /// ADR 0007: the insert of a call with ordering keys, as one command of <paramref name="keys"/> + 1 statements that must run in
    /// one transaction. First one upsert per distinct key, in the order the parameters give (the store sorts them, so concurrent
    /// calls lock keys in the same order): it locks the key's row until the transaction ends and adds the call's count to
    /// <c>last_seq</c>. Then the rows, each reading its key's new <c>last_seq</c> (its own update, which the row lock protects) and
    /// storing <c>last_seq - offset</c>, so the call's rows of a key get the numbers after every earlier committed call, in list
    /// order. Parameters: <c>@k{g}</c> and <c>@n{g}</c> (key and row count) per key; per row, those of <see cref="GetInsert"/> plus
    /// <c>@ok{i}</c> (the row's key, stored), <c>@ks{i}</c> (the key as upserted, to look up) and <c>@os{i}</c> (the number of the
    /// key's rows after this one in the call); all three NULL for a row without a key. No deprecated <c>VALUES()</c> function and no
    /// MySQL-only row alias: the increment repeats the parameter, so the text is the same on MySQL and MariaDB.
    /// </summary>
    public string GetKeyedInsert(int keys, int rows)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(rows, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, OutboxLimits.MaxEnqueueBatchSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(keys, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(keys, rows);
        // One key per call is what EnqueueManyAsync sends; only those small statements are cached (MY-03).
        return keys == 1 && rows <= MaxCachedInsertRows
            ? _keyedInserts.GetOrAdd(rows, static (count, sql) => sql.BuildInsert(count, keys: 1), this)
            : BuildInsert(rows, keys);
    }

    /// <summary>
    /// Step 2 of a claim: leases the chosen rows, all still locked by step 1, and counts the attempt (invariant 10). The status and
    /// due-time re-check matches the Oracle provider's (OR-01). Parameters <c>@i0</c>.. (hex IDs), <c>@lock_token</c>,
    /// <c>@worker_id</c>, <c>@lease_us</c>; with <paramref name="keyed"/> &gt; 0, also <c>@c{j}</c>, <c>@k{j}</c> and <c>@s{j}</c>
    /// (hex ID, key and sequence of each keyed candidate, padded by repeating the last one).
    /// </summary>
    /// <remarks>
    /// <para>
    /// ADR 0007 head re-check, for batches with keyed rows. Step 1's head check reads a snapshot taken when its statement began, but
    /// its locking scan returns the latest committed rows: a row committed after that snapshot can be locked while the earlier row
    /// of its key, committed just before it, is not in the snapshot. This statement begins after every candidate is locked (and so
    /// committed), and its read sees every earlier row of their keys: a fresh snapshot under READ COMMITTED, or the latest
    /// committed rows when the server reads them with shared locks.
    /// </para>
    /// <para>
    /// MySQL rejects a subquery on the table being updated (error 1093), except through a derived table that is materialized
    /// first. A UNION is never merged, so this one always is, on MySQL and MariaDB. Each of its parts is a range scan bounded by
    /// one candidate's key and sequence (<c>ordering_seq &lt; @s{j}</c>), which ends at the candidate's own index entry. It therefore
    /// never reads the key's later rows, among them uncommitted ones an enqueuer still holds, even with shared locks; it returns
    /// the candidates that have an earlier Pending or Processing row, and those are not leased.
    /// </para>
    /// </remarks>
    public string GetClaimUpdate(int bucket, int keyed) =>
        _claimUpdates.GetOrAdd(
            (bucket, keyed),
            static (key, sql) =>
            {
                var text = new StringBuilder(
                    $"UPDATE {sql.Table} SET status = 1, lock_token = UNHEX(@lock_token), locked_by = @worker_id, attempt_count = attempt_count + 1, " +
                    $"last_attempt_at = {Now}, available_at = DATE_ADD({Now}, INTERVAL @lease_us MICROSECOND) " +
                    $"WHERE id IN ({UnhexList("i", key.Bucket)}) AND status IN (0, 1) AND available_at <= {Now}");
                if (key.Keyed > 0)
                {
                    text.Append(" AND id NOT IN (SELECT b.id FROM (");
                    for (var j = 0; j < key.Keyed; j++)
                    {
                        var n = j.ToString(CultureInfo.InvariantCulture);
                        text.Append(j == 0 ? string.Empty : " UNION ")
                            .Append(CultureInfo.InvariantCulture, $"SELECT UNHEX(@c{n}) AS id FROM {sql.Table} AS e FORCE INDEX ({Quote(sql.OrderingIndexName)}) ")
                            .Append(CultureInfo.InvariantCulture, $"WHERE e.head_key = @k{n} AND e.ordering_seq < @s{n}");
                    }

                    text.Append(") AS b)");
                }

                return text.ToString();
            },
            this);

    /// <summary>Step 2 of a claim whose candidates have no ordering key (see <see cref="GetClaimUpdate(int, int)"/>).</summary>
    public string GetClaimUpdate(int bucket) => GetClaimUpdate(bucket, keyed: 0);

    /// <summary>Step 3 of a claim: reads the rows this claim leased. Parameters <c>@i0</c>.. and <c>@lock_token</c>.</summary>
    public string GetClaimedRows(int bucket) =>
        _claimedRows.GetOrAdd(
            bucket,
            static (size, sql) => $"SELECT {sql._columns} FROM {sql.Table} WHERE id IN ({UnhexList("i", size)}) AND lock_token = UNHEX(@lock_token)",
            this);

    /// <summary>
    /// ADR 0003 batch, step 1: locks the batch's rows in primary key order (BA-07) and returns their current tokens, so the store keeps
    /// only the items whose token still matches. Parameters <c>@i0</c>...
    /// </summary>
    public string GetLockForBatch(int bucket) =>
        _lockForBatch.GetOrAdd(
            bucket,
            static (size, sql) => $"SELECT HEX(id), HEX(lock_token) FROM {sql.Table} WHERE id IN ({UnhexList("i", size)}) ORDER BY id FOR UPDATE",
            this);

    /// <summary>
    /// ADR 0003 batch, step 2: changes exactly the matching rows, which step 1 holds locked, guarded by (id, lock_token) pairs.
    /// Parameters <c>@i0</c>.. and <c>@t0</c>...
    /// </summary>
    public string GetBatchUpdate(int bucket, bool delivered) =>
        _batchUpdates.GetOrAdd(
            (bucket, delivered),
            static (key, sql) =>
                $"UPDATE {sql.Table} SET " +
                (key.Delivered
                    ? $"status = 2, delivered_at = {Now}, lock_token = NULL"
                    : $"status = 0, available_at = {Now}, attempt_count = GREATEST(attempt_count - 1, 0), lock_token = NULL, locked_by = NULL") +
                $" WHERE (id, lock_token) IN ({PairList(key.Bucket)})",
            this);

    /// <summary>
    /// ADR 0007 key cleanup, step 2: deletes the key rows that <see cref="SelectIdleKeys"/> locked in the same transaction, if they
    /// are still idle. Step 1's NOT EXISTS is a consistent read, so it can miss a message committed after its snapshot but before
    /// the key row was locked (review KO-01). This statement checks again: under READ COMMITTED it reads a fresh snapshot, and
    /// under REPEATABLE READ the subquery of a DELETE is a locking read of the latest committed rows. A later keyed enqueue has
    /// to update the key row first, so it waits for this transaction. Parameters <c>@k0</c>.. (the keys as read, padded by
    /// repeating the last one).
    /// </summary>
    public string GetDeleteKeys(int bucket) =>
        _deleteKeys.GetOrAdd(
            bucket,
            static (size, sql) =>
                // Single-table DELETE, with the outer table named in full: the multi-table form (DELETE k FROM ... AS k) fails
                // with "No database selected" on a connection without a default database, and MariaDB has no alias in the
                // single-table form.
                $"DELETE FROM {sql.Keys} WHERE ordering_key IN ({string.Join(", ", Enumerable.Range(0, size).Select(i => "@k" + i.ToString(CultureInfo.InvariantCulture)))}) " +
                $"AND NOT EXISTS (SELECT 1 FROM {sql.Table} AS m FORCE INDEX ({Quote(sql.OrderingIndexName)}) WHERE m.head_key = {sql.Keys}.ordering_key)",
            this);

    /// <summary><c>(UNHEX(@i0), UNHEX(@t0)), ...</c>: each batch row is guarded by its own token in SQL as well (MY-06).</summary>
    private static string PairList(int count) =>
        string.Join(", ", Enumerable.Range(0, count).Select(i => $"(UNHEX(@i{i.ToString(CultureInfo.InvariantCulture)}), UNHEX(@t{i.ToString(CultureInfo.InvariantCulture)}))"));

    /// <summary>
    /// The admin page query: the narrow keys are filtered, sorted and paged first, then the page's full rows are fetched by primary
    /// key (as the other providers do, CR-21).
    /// </summary>
    public string GetQuery(bool byStatus, bool byType, bool createdAfter, bool createdBefore, bool byDestination = false)
    {
        var keys = new StringBuilder($"SELECT id, created_at FROM {Table}");
        var separator = " WHERE ";
        void Filter(bool apply, string condition)
        {
            if (apply)
            {
                keys.Append(separator).Append(condition);
                separator = " AND ";
            }
        }

        Filter(byStatus, "status = @status");
        Filter(byType, "message_type = @message_type");
        Filter(createdAfter, "created_at >= @created_after");
        Filter(createdBefore, "created_at < @created_before");
        Filter(byDestination, "destination = @destination"); // ADR 0008
        keys.Append(" ORDER BY created_at, id LIMIT @take OFFSET @skip");

        var columns = string.Join(", ", DetailColumns.Select(c => c.StartsWith("HEX(", StringComparison.Ordinal) ? "HEX(m.id)" : "m." + c));
        return $"SELECT {columns} FROM ({keys}) k JOIN {Table} m ON m.id = k.id ORDER BY k.created_at, k.id";
    }

    private static string UnhexList(string prefix, int count) =>
        string.Join(", ", Enumerable.Range(0, count).Select(i => $"UNHEX(@{prefix}{i.ToString(CultureInfo.InvariantCulture)})"));

    private string Qualify(string name) => Schema is null ? Quote(name) : Quote(Schema) + "." + Quote(name);

    private static string Quote(string identifier) => "`" + identifier + "`";

    private static string CountIndexes(string database, string table, params string[] indexes) =>
        "(SELECT COUNT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS " +
        $"WHERE TABLE_SCHEMA = {database} AND TABLE_NAME = '{table}' AND INDEX_NAME IN ({string.Join(", ", indexes.Select(i => "'" + i + "'"))}))";

    private static string CountColumns(string database, string table, string[] columns) =>
        "(SELECT COUNT(*) FROM information_schema.COLUMNS " +
        $"WHERE TABLE_SCHEMA = {database} AND TABLE_NAME = '{table}' AND COLUMN_NAME IN ({string.Join(", ", columns.Select(c => "'" + c + "'"))}))";

    /// <summary>The insert of <see cref="GetInsert"/> (<paramref name="keys"/> = 0) or of <see cref="GetKeyedInsert"/>.</summary>
    private string BuildInsert(int rows, int keys)
    {
        var sql = new StringBuilder();
        for (var g = 0; g < keys; g++)
        {
            var n = g.ToString(CultureInfo.InvariantCulture);
            sql.Append(CultureInfo.InvariantCulture, $"INSERT INTO {Keys} (ordering_key, last_seq, updated_at) VALUES (@k{n}, @n{n}, {Now}) ")
               .Append(CultureInfo.InvariantCulture, $"ON DUPLICATE KEY UPDATE last_seq = last_seq + @n{n}, updated_at = {Now}; ");
        }

        sql.Append(
            $"INSERT INTO {Table} (id, message_type, destination, payload, content_type, headers, correlation_id, causation_id, " +
            "status, attempt_count, created_at, scheduled_at, available_at")
           .Append(keys > 0 ? ", ordering_key, ordering_seq) VALUES " : ") VALUES ");
        for (var i = 0; i < rows; i++)
        {
            var n = i.ToString(CultureInfo.InvariantCulture);
            var due = $"COALESCE(@da{n}, DATE_ADD({Now}, INTERVAL COALESCE(@dl{n}, 0) MICROSECOND))";
            sql.Append(i == 0 ? string.Empty : ", ")
               .Append(CultureInfo.InvariantCulture, $"(UNHEX(@id{n}), @mt{n}, @de{n}, @pl{n}, @ct{n}, @hd{n}, @co{n}, @ca{n}, 0, 0, {Now}, {due}, {due}");
            if (keys > 0)
            {
                sql.Append(CultureInfo.InvariantCulture, $", @ok{n}, (SELECT k.last_seq FROM {Keys} AS k WHERE k.ordering_key = @ks{n}) - @os{n}");
            }

            sql.Append(')');
        }

        return sql.ToString();
    }

    private static string RequeueMany(string table, bool filterByType) =>
        $"UPDATE {table} SET status = 0, available_at = {Now}, attempt_count = 0, dead_lettered_at = NULL, lock_token = NULL " +
        "WHERE dead_at IS NOT NULL" + (filterByType ? " AND message_type = @message_type" : string.Empty) +
        " ORDER BY dead_at LIMIT @max_count";

    /// <summary>
    /// Splits the rendered create script into the part before the guarded upgrade steps, the steps, and the part after them.
    /// EnsureCreatedAsync runs the two parts as they are and each step's check and statement itself, because the script's steps
    /// keep their statement in a user variable, which MySqlConnector accepts only with <c>AllowUserVariables=true</c>.
    /// </summary>
    private static (string Before, IReadOnlyList<SchemaUpgradeStep> Steps, string After) SplitScript(string script)
    {
        var begin = script.IndexOf(UpgradeBegin, StringComparison.Ordinal);
        var end = script.IndexOf(UpgradeEnd, StringComparison.Ordinal);
        if (begin < 0 || end < begin)
        {
            throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' has no upgrade section.");
        }

        var section = script[begin..end];
        var steps = UpgradeStepPattern().Matches(section)
            .Select(m => new SchemaUpgradeStep("SELECT EXISTS (" + m.Groups["check"].Value + ")", m.Groups["statement"].Value))
            .ToArray();
        var declared = 0;
        for (var at = section.IndexOf(UpgradeStepStart, StringComparison.Ordinal); at >= 0; at = section.IndexOf(UpgradeStepStart, at + 1, StringComparison.Ordinal))
        {
            declared++;
        }

        if (steps.Length == 0 || steps.Length != declared)
        {
            throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' has {declared} upgrade steps, of which {steps.Length} could be read.");
        }

        // The part before ends at its last statement, without the comments that introduce the steps.
        var before = script[..begin];
        return (before[..(before.LastIndexOf(';') + 1)], steps, script[(end + UpgradeEnd.Length)..]);
    }

    /// <summary>One guarded step: <c>SET @dbrelay_ddl = IF(EXISTS (check), 'DO 0', 'statement');</c>.</summary>
    [GeneratedRegex(
        @"SET @dbrelay_ddl = IF\(EXISTS \((?<check>SELECT 1 FROM information_schema\.[^;]*?)\),\s*'DO 0',\s*'(?<statement>ALTER TABLE [^';]+)'\);",
        RegexOptions.Singleline | RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex UpgradeStepPattern();

    /// <summary>
    /// Builds <c>prefix + table + suffix</c>, shortened deterministically with a hash of the full table name when it would exceed
    /// MySQL's 64-character identifier limit.
    /// </summary>
    private static string BoundedName(string prefix, string table, string suffix)
    {
        var name = prefix + table + suffix;
        if (name.Length <= MaxIdentifierLength)
        {
            return name;
        }

        var hash = "_" + Fnv1a(table).ToString("x8", CultureInfo.InvariantCulture);
        var keep = MaxIdentifierLength - prefix.Length - suffix.Length - hash.Length;
        return prefix + table[..keep] + hash + suffix;
    }

    private static uint Fnv1a(string value)
    {
        var hash = 2166136261u;
        foreach (var c in value)
        {
            hash ^= c;
            hash *= 16777619u;
        }

        return hash;
    }

    private static string LoadScript()
    {
        using var stream = typeof(MySqlOutboxSql).Assembly.GetManifestResourceStream(ScriptResourceName)
            ?? throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' is missing from {typeof(MySqlOutboxSql).Assembly.GetName().Name}.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}

/// <summary>
/// One guarded step of the version 1 to 2 upgrade: <paramref name="ExistsQuery"/> returns 1 when the object is already there;
/// otherwise <paramref name="Statement"/> adds it.
/// </summary>
/// <param name="ExistsQuery">A <c>SELECT EXISTS (...)</c> over information_schema.</param>
/// <param name="Statement">The <c>ALTER TABLE ... ADD ...</c> statement.</param>
internal sealed record SchemaUpgradeStep(string ExistsQuery, string Statement);
