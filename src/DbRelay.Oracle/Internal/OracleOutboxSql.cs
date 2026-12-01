using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using DbRelay.Storage;

namespace DbRelay.Oracle.Internal;

/// <summary>
/// The SQL text of the Oracle provider, built once from validated identifiers. Names are upper-cased and quoted; every value is
/// a <c>:name</c> parameter. All times come from the database clock (<c>SYS_EXTRACT_UTC(SYSTIMESTAMP)</c>), stored as UTC.
/// </summary>
internal sealed class OracleOutboxSql
{
    internal const string ScriptResourceName = "DbRelay.Oracle.Scripts.001_create_outbox.sql";

    /// <summary>The version table shared by every outbox table in a schema. A prefixed name, because it shares the application's schema.</summary>
    internal const string VersionTableName = "DBRELAY_SCHEMA_VERSION";

    /// <summary>
    /// Rows per multi-row insert. Oracle allows at most 999 columns across all INTO clauses of an <c>INSERT ALL</c>, and each row
    /// sets 10 columns.
    /// </summary>
    internal const int MaxInsertRowsPerStatement = 90;

    /// <summary>Rows per <c>INSERT ALL</c> of a keyed insert (ADR 0007), where each row also sets its ordering key and sequence: 12 columns.</summary>
    internal const int MaxKeyedInsertRowsPerStatement = 83;

    /// <summary>Columns set by each row of a keyed insert.</summary>
    internal const int KeyedInsertColumns = 12;

    /// <summary>Upper bound for rows deleted or requeued by one statement.</summary>
    internal const int MaxRowsPerBulkStatement = 1000;

    /// <summary>Hexadecimal characters per GUID in the ID lists passed to and from PL/SQL (16 bytes).</summary>
    internal const int HexPerId = 32;

    /// <summary>The number of indexes <see cref="HealthCheck"/> requires to be valid (see there).</summary>
    internal const int HealthCheckIndexCount = 5;

    private const int MaxIdentifierLength = 128;

    internal const string Now = "SYS_EXTRACT_UTC(SYSTIMESTAMP)";

    /// <summary>The claim index's leading expression. Statements must use exactly this text so the optimizer matches the index.</summary>
    internal const string ClaimKey = "(CASE WHEN STATUS IN (0, 1) THEN AVAILABLE_AT END)";

    internal const string ClaimStatusKey = "(CASE WHEN STATUS IN (0, 1) THEN STATUS END)";

    internal const string CleanupKey = "(CASE WHEN STATUS = 2 THEN DELIVERED_AT END)";

    internal const string DeadKey = "(CASE WHEN STATUS = 3 THEN DEAD_LETTERED_AT END)";

    /// <summary>
    /// The ordering index's key expressions (ADR 0007): the key and sequence of pending and leased rows; NULL for every other row,
    /// so the index holds only keyed rows in status 0 or 1. Statements must use exactly this text so the optimizer matches the index.
    /// </summary>
    internal const string OrderingKeyKey = "(CASE WHEN STATUS IN (0, 1) THEN ORDERING_KEY END)";

    internal const string OrderingSeqKey = "(CASE WHEN STATUS IN (0, 1) THEN ORDERING_SEQ END)";

    /// <summary>Columns read into an <c>OutboxMessageDetails</c>, in ordinal order (see <c>OracleOutboxStore.ReadDetails</c>).</summary>
    internal static readonly string[] DetailColumns =
    [
        "ID", "MESSAGE_TYPE", "DESTINATION", "PAYLOAD", "CONTENT_TYPE", "HEADERS", "CORRELATION_ID", "CAUSATION_ID", "STATUS",
        "ATTEMPT_COUNT", "CREATED_AT", "SCHEDULED_AT", "AVAILABLE_AT", "LOCKED_BY", "LAST_ATTEMPT_AT", "DELIVERED_AT",
        "DEAD_LETTERED_AT", "LAST_ERROR", "ORDERING_KEY", "ORDERING_SEQ",
    ];

    private readonly ConcurrentDictionary<int, string> _inserts = new();
    private readonly ConcurrentDictionary<int, string> _keyedInserts = new();
    private readonly ConcurrentDictionary<int, string> _claimedRows = new();
    private readonly string _columns;

    public OracleOutboxSql(string? schema, string tableName)
    {
        Schema = schema?.ToUpperInvariant();
        TableName = tableName.ToUpperInvariant();
        Table = Qualify(TableName);
        VersionTable = Qualify(VersionTableName);
        PrimaryKeyName = BoundedName("PK_", TableName, string.Empty);
        StatusConstraintName = BoundedName("CK_", TableName, "_STATUS");
        IdConstraintName = BoundedName("CK_", TableName, "_ID");
        ClaimIndexName = BoundedName("IX_", TableName, "_CLAIM");
        CleanupIndexName = BoundedName("IX_", TableName, "_CLEANUP");
        DeadIndexName = BoundedName("IX_", TableName, "_DEAD");
        OrderingIndexName = BoundedName("IX_", TableName, "_ORDERING");
        KeysTableName = BoundedName(string.Empty, TableName, "_KEYS");
        KeysPrimaryKeyName = BoundedName("PK_", TableName, "_KEYS");
        KeysIdleIndexName = BoundedName("IX_", TableName, "_KEYS_IDLE");
        KeysTable = Qualify(KeysTableName);

        _columns = string.Join(", ", DetailColumns);
        var table = Table;
        var keys = KeysTable;

        // The owner of the table, for the data dictionary: the configured schema, or the schema unqualified names resolve to.
        var owner = Schema is null ? "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')" : "'" + Schema + "'";

        CreateScript = LoadScript()
            .Replace("{{table}}", table, StringComparison.Ordinal)
            .Replace("{{table_name}}", TableName, StringComparison.Ordinal)
            .Replace("{{owner}}", owner, StringComparison.Ordinal)
            .Replace("{{version_table}}", VersionTable, StringComparison.Ordinal)
            .Replace("{{pk}}", PrimaryKeyName, StringComparison.Ordinal)
            .Replace("{{ck_status}}", StatusConstraintName, StringComparison.Ordinal)
            .Replace("{{ck_id}}", IdConstraintName, StringComparison.Ordinal)
            .Replace("{{ix_claim}}", Qualify(ClaimIndexName), StringComparison.Ordinal)
            .Replace("{{ix_cleanup}}", Qualify(CleanupIndexName), StringComparison.Ordinal)
            .Replace("{{ix_dead}}", Qualify(DeadIndexName), StringComparison.Ordinal)
            .Replace("{{ix_ordering}}", Qualify(OrderingIndexName), StringComparison.Ordinal)
            .Replace("{{keys}}", keys, StringComparison.Ordinal)
            .Replace("{{pk_keys}}", KeysPrimaryKeyName, StringComparison.Ordinal)
            .Replace("{{ix_keys_idle}}", Qualify(KeysIdleIndexName), StringComparison.Ordinal);
        CreateBlock = ToExecutableBlock(CreateScript);

        // One PL/SQL block, autocommitted as one statement. FOR UPDATE SKIP LOCKED locks rows as they are fetched, one at a time
        // (an explicit FETCH, not a cursor FOR loop, which PL/SQL would bulk-fetch 100 rows at a time and so lock rows it does not
        // claim). FETCH FIRST and ROWNUM cannot be combined with SKIP LOCKED: they limit the rows before locked ones are skipped.
        // ADR 0004 payload budget: a row is claimed only while the payloads claimed before it total less than :max_payload_bytes,
        // so the first row is always claimed. :claimed_ids returns the claimed IDs in claim order (32 hex digits per ID); the store
        // then reads those rows with GetClaimedRows (OR-11). :pause_ms is a test seam (zero in production): it holds the cursor
        // open between choosing the candidates and locking them, so a test can change a row in that gap (OR-01). DBMS_SESSION is
        // reached through EXECUTE IMMEDIATE, so the block compiles even where its EXECUTE privilege has been revoked.
        // ADR 0007: the cursor and the OR-01 re-check both apply the head check (see HeadCheck), so a keyed row is claimed only
        // while no row of its key with a lower sequence is pending or leased. The re-check's subquery reads the data committed when
        // the UPDATE starts, so it also sees anything committed after the cursor was opened.
        Claim =
            $"""
            DECLARE
                v_now   TIMESTAMP(6) := {Now};
                v_until TIMESTAMP(6);
                v_bytes NUMBER := 0;
                v_count PLS_INTEGER := 0;
                v_ids   VARCHAR2(32767);
                v_rid   ROWID;
                v_id    RAW(16);
                v_size  NUMBER;
                CURSOR c_due IS
                    {ClaimCandidates("v_now")};
            BEGIN
                v_until := v_now + NUMTODSINTERVAL(:lease_ms / 1000, 'SECOND');
                OPEN c_due;
                IF :pause_ms > 0 THEN
                    EXECUTE IMMEDIATE 'BEGIN DBMS_SESSION.SLEEP(:s); END;' USING :pause_ms / 1000;
                END IF;
                LOOP
                    FETCH c_due INTO v_rid, v_id, v_size;
                    EXIT WHEN c_due%NOTFOUND;
                    EXIT WHEN v_count > 0 AND v_bytes >= :max_payload_bytes;
                    -- OR-01: the cursor chose this row from its read snapshot, but locked the current version at fetch time. Re-check
                    -- the claim condition against that current version, so a row another session claimed or acknowledged in between is
                    -- never claimed twice, and count only rows actually updated.
                    UPDATE {table} u
                       SET STATUS = 1, LOCK_TOKEN = :lock_token, LOCKED_BY = :worker_id, ATTEMPT_COUNT = ATTEMPT_COUNT + 1,
                           LAST_ATTEMPT_AT = v_now, AVAILABLE_AT = v_until
                     WHERE ROWID = v_rid AND STATUS IN (0, 1) AND AVAILABLE_AT <= v_now
                       AND {HeadCheck("u")};
                    IF SQL%ROWCOUNT = 1 THEN
                        v_count := v_count + 1;
                        v_bytes := v_bytes + v_size;
                        v_ids := v_ids || RAWTOHEX(v_id);
                    END IF;
                    EXIT WHEN v_count >= :batch_size;
                END LOOP;
                CLOSE c_due;
                :claimed_ids := v_ids;
            END;
            """;

        MarkDelivered =
            $"UPDATE {table} SET STATUS = 2, DELIVERED_AT = {Now}, LOCK_TOKEN = NULL WHERE ID = :id AND LOCK_TOKEN = :lock_token";

        ScheduleRetry =
            $"UPDATE {table} SET STATUS = 0, AVAILABLE_AT = {Now} + NUMTODSINTERVAL(:delay_ms / 1000, 'SECOND'), LAST_ERROR = :error, " +
            "LOCK_TOKEN = NULL WHERE ID = :id AND LOCK_TOKEN = :lock_token";

        MarkDeadLettered =
            $"UPDATE {table} SET STATUS = 3, DEAD_LETTERED_AT = {Now}, LAST_ERROR = :error, LOCK_TOKEN = NULL " +
            "WHERE ID = :id AND LOCK_TOKEN = :lock_token";

        Release =
            $"UPDATE {table} SET STATUS = 0, AVAILABLE_AT = {Now}, ATTEMPT_COUNT = GREATEST(ATTEMPT_COUNT - 1, 0), " +
            "LOCK_TOKEN = NULL, LOCKED_BY = NULL WHERE ID = :id AND LOCK_TOKEN = :lock_token";

        MarkDeliveredBatch = GuardedBatch(table, "STATUS = 2, DELIVERED_AT = v_now, LOCK_TOKEN = NULL");
        ReleaseBatch = GuardedBatch(
            table, "STATUS = 0, AVAILABLE_AT = v_now, ATTEMPT_COUNT = GREATEST(ATTEMPT_COUNT - 1, 0), LOCK_TOKEN = NULL, LOCKED_BY = NULL");

        DeleteDelivered =
            $"""
            DECLARE
                TYPE t_rowids IS TABLE OF ROWID INDEX BY PLS_INTEGER;
                v_rowids t_rowids;
                v_cutoff TIMESTAMP(6) := {Now} - NUMTODSINTERVAL(:older_than_ms / 1000, 'SECOND');
                CURSOR c_old IS
                    {CleanupCandidates("v_cutoff")};
            BEGIN
                OPEN c_old;
                FETCH c_old BULK COLLECT INTO v_rowids LIMIT :max_count;
                CLOSE c_old;
                FORALL i IN 1 .. v_rowids.COUNT
                    DELETE FROM {table} WHERE ROWID = v_rowids(i);
                :affected := v_rowids.COUNT;
            END;
            """;

        // ADR 0007 key cleanup, like DeleteDelivered. SKIP LOCKED passes over keys an enqueuing transaction holds. The cursor
        // chose its rows from its read snapshot, but locks their current versions, so the DELETE checks both conditions again: a key
        // enqueued after the cursor opened has a fresh UPDATED_AT, and its new message is visible to the DELETE's own subquery.
        DeleteIdleKeys =
            $"""
            DECLARE
                TYPE t_rowids IS TABLE OF ROWID INDEX BY PLS_INTEGER;
                v_rowids t_rowids;
                v_cutoff TIMESTAMP(6) := {Now} - NUMTODSINTERVAL(:older_than_ms / 1000, 'SECOND');
                CURSOR c_idle IS
                    {IdleKeyCandidates("v_cutoff")};
            BEGIN
                OPEN c_idle;
                FETCH c_idle BULK COLLECT INTO v_rowids LIMIT :max_count;
                CLOSE c_idle;
                FORALL i IN 1 .. v_rowids.COUNT
                    DELETE FROM {keys} k WHERE ROWID = v_rowids(i) AND UPDATED_AT < v_cutoff AND {NoOpenMessage("k")};
                :affected := SQL%ROWCOUNT;
            END;
            """;

        SelectById = $"SELECT {_columns} FROM {table} WHERE ID = :id";

        // Each count reads only its function-based index (claim: STATUS IN (0, 1); cleanup: STATUS = 2; dead: STATUS = 3), hinted, so
        // no count scans the table whatever the optimizer statistics say. Pending and processing come from one scan of the claim
        // index: it holds exactly those rows, and its second key is the status (0 or 1), so its sum is the processing count.
        // (Comparing that key to a constant does not work: the optimizer simplifies "CASE ... END = 0" to "STATUS = 0", which no
        // longer matches the index, and scans the table.)
        Statistics =
            $"""
            SELECT
                c.total - c.processing,
                c.processing,
                (SELECT {Hint("INDEX_FFS", CleanupIndexName)} COUNT(*) FROM {table} t WHERE {CleanupKey} IS NOT NULL),
                (SELECT {Hint("INDEX_FFS", DeadIndexName)} COUNT(*) FROM {table} t WHERE {DeadKey} IS NOT NULL),
                (SELECT EXTRACT(DAY FROM age) * 86400000 + EXTRACT(HOUR FROM age) * 3600000 + EXTRACT(MINUTE FROM age) * 60000
                        + ROUND(EXTRACT(SECOND FROM age) * 1000)
                 FROM (SELECT {Hint("INDEX", ClaimIndexName)} {Now} - MIN({ClaimKey}) AS age FROM {table} t WHERE {ClaimKey} <= {Now}))
            FROM (SELECT {Hint("INDEX_FFS", ClaimIndexName)} COUNT(*) AS total, NVL(SUM({ClaimStatusKey}), 0) AS processing
                  FROM {table} t WHERE {ClaimKey} IS NOT NULL) c
            """;

        // ADR 0008: due messages per destination, oldest first, through the claim index's function-based key.
        DestinationBacklog =
            $"""
            SELECT DESTINATION, due,
                   EXTRACT(DAY FROM age) * 86400000 + EXTRACT(HOUR FROM age) * 3600000 + EXTRACT(MINUTE FROM age) * 60000
                   + ROUND(EXTRACT(SECOND FROM age) * 1000)
            FROM (SELECT DESTINATION, COUNT(*) AS due, MIN(due_at) AS oldest, {Now} - MIN(due_at) AS age
                  FROM (SELECT {Hint("INDEX", ClaimIndexName)} t.DESTINATION, {ClaimKey} AS due_at FROM {table} t WHERE {ClaimKey} <= {Now})
                  GROUP BY DESTINATION)
            ORDER BY oldest FETCH FIRST :max_destinations ROWS ONLY
            """;

        Requeue =
            $"UPDATE {table} SET STATUS = 0, AVAILABLE_AT = {Now}, ATTEMPT_COUNT = 0, DEAD_LETTERED_AT = NULL, LOCK_TOKEN = NULL " +
            "WHERE ID = :id AND STATUS = 3";

        RequeueDeadLettered = RequeueMany(table, filterByType: false);
        RequeueDeadLetteredOfType = RequeueMany(table, filterByType: true);

        // OR-12: the table must answer, and the indexes DbRelay's statements are hinted to must exist and be usable: the four
        // function-based indexes of the outbox table and the idle index of the key table (ADR 0007). Oracle ignores a hint whose
        // index is missing or unusable, so DbRelay would otherwise keep working with full table scans, slower by orders of
        // magnitude. A version 1 schema has no ordering index, so the check also reports a schema that EnsureCreatedAsync has
        // not upgraded yet.
        HealthCheck =
            $"""
            SELECT (SELECT COUNT(*) FROM {table} WHERE ROWNUM = 1),
                   (SELECT COUNT(*) FROM ALL_INDEXES
                    WHERE OWNER = {owner}
                      AND ((TABLE_NAME = '{TableName}'
                            AND INDEX_NAME IN ('{ClaimIndexName}', '{CleanupIndexName}', '{DeadIndexName}', '{OrderingIndexName}'))
                           OR (TABLE_NAME = '{KeysTableName}' AND INDEX_NAME = '{KeysIdleIndexName}'))
                      AND STATUS = 'VALID' AND (FUNCIDX_STATUS IS NULL OR FUNCIDX_STATUS = 'ENABLED'))
            FROM DUAL
            """;
    }

    public string? Schema { get; }

    public string TableName { get; }

    /// <summary>The quoted, optionally schema-qualified outbox table.</summary>
    public string Table { get; }

    public string VersionTable { get; }

    public string PrimaryKeyName { get; }

    public string StatusConstraintName { get; }

    public string IdConstraintName { get; }

    public string ClaimIndexName { get; }

    public string CleanupIndexName { get; }

    public string DeadIndexName { get; }

    /// <summary>The function-based index of the claim's head check (ADR 0007).</summary>
    public string OrderingIndexName { get; }

    /// <summary>The ordering key table's name (ADR 0007), <c>{table}_KEYS</c>.</summary>
    public string KeysTableName { get; }

    /// <summary>The quoted, optionally schema-qualified ordering key table.</summary>
    public string KeysTable { get; }

    public string KeysPrimaryKeyName { get; }

    public string KeysIdleIndexName { get; }

    /// <summary>The script for people and migration tools (ends with a SQL*Plus <c>/</c>).</summary>
    public string CreateScript { get; }

    /// <summary>The script as one executable PL/SQL block: from <c>DECLARE</c> to the final <c>END;</c>, so the header comments and the trailing <c>/</c> are removed, with LF line endings.</summary>
    public string CreateBlock { get; }

    public string Claim { get; }

    public string MarkDelivered { get; }

    public string ScheduleRetry { get; }

    public string MarkDeadLettered { get; }

    public string Release { get; }

    public string MarkDeliveredBatch { get; }

    public string ReleaseBatch { get; }

    public string DeleteDelivered { get; }

    /// <summary>Deletes up to <c>:max_count</c> idle ordering keys (ADR 0007); <c>:affected</c> returns how many.</summary>
    public string DeleteIdleKeys { get; }

    public string SelectById { get; }

    public string Statistics { get; }

    public string DestinationBacklog { get; }

    public string Requeue { get; }

    public string RequeueDeadLettered { get; }

    public string RequeueDeadLetteredOfType { get; }

    public string HealthCheck { get; }

    /// <summary>
    /// The statement inserting <paramref name="rows"/> rows (1 to <see cref="OutboxLimits.MaxEnqueueBatchSize"/>), with parameters
    /// <c>:id{i}</c>, <c>:mt{i}</c>, <c>:de{i}</c>, <c>:pl{i}</c>, <c>:ct{i}</c>, <c>:hd{i}</c>, <c>:co{i}</c>, <c>:ca{i}</c>,
    /// <c>:da{i}</c> and <c>:dl{i}</c>, always stored all-or-nothing:
    /// <list type="bullet">
    /// <item>up to <see cref="MaxInsertRowsPerStatement"/> rows: one <c>INSERT ALL</c> statement (cached by row count);</item>
    /// <item>more: one anonymous PL/SQL block of <c>INSERT ALL</c> statements. Oracle runs a block called from the client as one
    /// statement, so an error rolls back everything it inserted (OR-04). DbRelay never needs to begin a transaction on the caller's
    /// connection, and a failed call never leaves part of its rows in the caller's transaction.</item>
    /// </list>
    /// </summary>
    public string GetInsert(int rows)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(rows, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(rows, OutboxLimits.MaxEnqueueBatchSize);
        if (rows <= MaxInsertRowsPerStatement)
        {
            return _inserts.GetOrAdd(rows, static (count, sql) => sql.BuildInsertAll(0, count, keyIndexes: null), this);
        }

        // Not cached: a block for 1,000 rows is about 300 KB of text, and its parse cost is small next to sending the rows.
        var block = new StringBuilder("BEGIN\n");
        for (var start = 0; start < rows; start += MaxInsertRowsPerStatement)
        {
            block.Append(BuildInsertAll(start, Math.Min(MaxInsertRowsPerStatement, rows - start), keyIndexes: null)).Append(";\n");
        }

        return block.Append("END;").ToString();
    }

    /// <summary>
    /// The anonymous PL/SQL block inserting a call's records when at least one has an ordering key (ADR 0007). Record <c>i</c>'s key
    /// is key number <paramref name="keyIndexes"/>[i] of the call's distinct keys, which are in ordinal order, or -1 when it has none.
    /// Parameters: <c>:k{j}</c> (key) and <c>:n{j}</c> (its record count) per key, the ten insert parameters of
    /// <see cref="GetInsert"/> per record, and <c>:os{i}</c> (the record's 1-based position among its key's records) per keyed record.
    /// <list type="bullet">
    /// <item>First it locks each key's row in the key table, in key order, and reserves the key's next <c>:n{j}</c> sequence numbers
    /// (see <see cref="ReserveProcedure"/>). The lock lasts until the inserting transaction ends.</item>
    /// <item>Then it inserts the records with <c>ORDERING_SEQ</c> = the key's last sequence before the call + position, in
    /// <c>INSERT ALL</c> statements of up to <see cref="MaxKeyedInsertRowsPerStatement"/> rows.</item>
    /// </list>
    /// Oracle runs the block as one statement, so the key locks, the reserved numbers and the rows are all-or-nothing, even without
    /// a caller transaction (it is then autocommitted as one call). Texts for the common layout, every record with the same key, are
    /// cached by row count.
    /// </summary>
    public string GetKeyedInsert(IReadOnlyList<int> keyIndexes, int keyCount)
    {
        ArgumentNullException.ThrowIfNull(keyIndexes);
        ArgumentOutOfRangeException.ThrowIfLessThan(keyIndexes.Count, 1, nameof(keyIndexes));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(keyIndexes.Count, OutboxLimits.MaxEnqueueBatchSize, nameof(keyIndexes));
        ArgumentOutOfRangeException.ThrowIfLessThan(keyCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(keyCount, keyIndexes.Count);
        foreach (var index in keyIndexes)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(index, -1, nameof(keyIndexes));
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, keyCount, nameof(keyIndexes));
        }

        if (keyCount == 1 && keyIndexes.Count <= MaxKeyedInsertRowsPerStatement && keyIndexes.All(index => index == 0))
        {
            return _keyedInserts.GetOrAdd(keyIndexes.Count, static (count, sql) => sql.BuildKeyedInsert(new int[count], 1), this);
        }

        return BuildKeyedInsert(keyIndexes, keyCount);
    }

    private string BuildKeyedInsert(IReadOnlyList<int> keyIndexes, int keyCount)
    {
        var block = new StringBuilder("DECLARE\n");
        block.Append("    v_now TIMESTAMP(6) := ").Append(Now).Append(";\n");
        for (var j = 0; j < keyCount; j++)
        {
            var key = j.ToString(CultureInfo.InvariantCulture);
            block.Append("    v_k").Append(key).Append(" NVARCHAR2(").Append(OutboxLimits.MaxOrderingKeyLength.ToString(CultureInfo.InvariantCulture))
                .Append(") := :k").Append(key).Append(";\n");
            block.Append("    v_b").Append(key).Append(" NUMBER;\n");
        }

        block.Append(ReserveProcedure).Append("BEGIN\n");
        for (var j = 0; j < keyCount; j++)
        {
            var key = j.ToString(CultureInfo.InvariantCulture);
            block.Append("    reserve(v_k").Append(key).Append(", :n").Append(key).Append(", v_b").Append(key).Append(");\n");
        }

        for (var start = 0; start < keyIndexes.Count; start += MaxKeyedInsertRowsPerStatement)
        {
            block.Append(BuildInsertAll(start, Math.Min(MaxKeyedInsertRowsPerStatement, keyIndexes.Count - start), keyIndexes)).Append(";\n");
        }

        return block.Append("END;").ToString();
    }

    /// <summary>
    /// The local procedure of <see cref="GetKeyedInsert"/>: locks <c>p_key</c>'s row in the key table and reserves <c>p_count</c>
    /// sequence numbers after its last one; <c>p_base</c> receives the last number before them. Oracle's <c>MERGE</c> is not an
    /// atomic upsert (two sessions can both decide to insert a new key, and one then fails with ORA-00001), so it updates first and
    /// inserts only when the key has no row:
    /// <list type="bullet">
    /// <item>An existing key: the <c>UPDATE</c> locks the row (waiting for any transaction holding it) and increments the committed
    /// <c>LAST_SEQ</c>.</item>
    /// <item>A new key used by two transactions at once: both updates find no row, and the second insert waits on the primary key
    /// for the first transaction. If that one commits, the insert fails with DUP_VAL_ON_INDEX, only that statement is rolled back,
    /// and the loop updates the now visible row. If it rolls back, the insert succeeds and the numbering starts at 1.</item>
    /// <item>The third attempt covers a key row that the idle key cleanup deleted in between. If that insert still finds a duplicate,
    /// the error is raised. That happens under SERIALIZABLE isolation, where a key row committed after the caller's transaction began
    /// stays invisible to its <c>UPDATE</c>; in READ COMMITTED the second attempt always sees it.</item>
    /// </list>
    /// </summary>
    private string ReserveProcedure =>
        $"""
            PROCEDURE reserve(p_key IN NVARCHAR2, p_count IN PLS_INTEGER, p_base OUT NUMBER) IS
                v_last NUMBER;
            BEGIN
                FOR attempt IN 1 .. 3 LOOP
                    UPDATE {KeysTable} SET LAST_SEQ = LAST_SEQ + p_count, UPDATED_AT = v_now WHERE ORDERING_KEY = p_key
                    RETURNING LAST_SEQ INTO v_last;
                    IF SQL%ROWCOUNT = 1 THEN
                        p_base := v_last - p_count;
                        RETURN;
                    END IF;
                    BEGIN
                        INSERT INTO {KeysTable} (ORDERING_KEY, LAST_SEQ, UPDATED_AT) VALUES (p_key, p_count, v_now);
                        p_base := 0;
                        RETURN;
                    EXCEPTION
                        WHEN DUP_VAL_ON_INDEX THEN
                            IF attempt = 3 THEN
                                RAISE;
                            END IF;
                    END;
                END LOOP;
            END;

        """;

    /// <summary>Claimed rows are read in buckets of these sizes, padded by repeating the last ID, so few statement texts exist.</summary>
    internal static readonly int[] ClaimedRowBuckets = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, OutboxLimits.MaxClaimBatchSize];

    /// <summary>
    /// Reads the rows a claim just leased, by primary key, with parameters <c>:i0</c> to <c>:i{bucket - 1}</c>. A plain query on a
    /// DbRelay command, so the payloads and texts come back inline with the rows (<c>InitialLOBFetchSize = -1</c>), not one round trip
    /// per LOB (OR-11).
    /// </summary>
    public string GetClaimedRows(int bucket) =>
        _claimedRows.GetOrAdd(
            bucket,
            static (size, sql) =>
                $"SELECT {sql._columns} FROM {sql.Table} WHERE ID IN ({string.Join(", ", Enumerable.Range(0, size).Select(i => ":i" + i.ToString(CultureInfo.InvariantCulture)))})",
            this);

    /// <summary>The smallest bucket of <see cref="ClaimedRowBuckets"/> that holds <paramref name="count"/> IDs.</summary>
    internal static int ClaimedRowBucketFor(int count) => ClaimedRowBuckets.First(b => b >= count);

    /// <summary>
    /// The admin page query: the narrow keys are filtered, sorted and paged first, then the page's full rows are fetched by primary
    /// key (as the other providers do, CR-21).
    /// </summary>
    public string GetQuery(bool byStatus, bool byType, bool createdAfter, bool createdBefore, bool byDestination = false)
    {
        var keys = new StringBuilder($"SELECT ID, CREATED_AT FROM {Table}");
        var separator = " WHERE ";
        void Filter(bool apply, string condition)
        {
            if (apply)
            {
                keys.Append(separator).Append(condition);
                separator = " AND ";
            }
        }

        Filter(byStatus, "STATUS = :status");
        Filter(byType, "MESSAGE_TYPE = :message_type");
        Filter(createdAfter, "CREATED_AT >= :created_after");
        Filter(createdBefore, "CREATED_AT < :created_before");
        Filter(byDestination, "DESTINATION = :destination"); // ADR 0008
        keys.Append(" ORDER BY CREATED_AT, ID OFFSET :skip ROWS FETCH NEXT :take ROWS ONLY");

        var columns = string.Join(", ", DetailColumns.Select(c => "m." + c));
        return $"SELECT {columns} FROM ({keys}) k JOIN {Table} m ON m.ID = k.ID ORDER BY k.CREATED_AT, k.ID";
    }

    private string Qualify(string name) => Schema is null ? Quote(name) : Quote(Schema) + "." + Quote(name);

    private static string Quote(string identifier) => "\"" + identifier + "\"";

    /// <summary>
    /// One statement inserting rows <paramref name="start"/> to <paramref name="start"/> + <paramref name="count"/> - 1. Without
    /// <paramref name="keyIndexes"/>, the version 1 columns only. With them (inside <see cref="GetKeyedInsert"/>'s block), every row
    /// also sets its ordering key and sequence from the block's variables <c>v_k{j}</c> and <c>v_b{j}</c>, or NULL for a row without
    /// a key.
    /// </summary>
    private string BuildInsertAll(int start, int count, IReadOnlyList<int>? keyIndexes)
    {
        const string Columns = "(ID, MESSAGE_TYPE, DESTINATION, PAYLOAD, CONTENT_TYPE, HEADERS, CORRELATION_ID, CAUSATION_ID, SCHEDULED_AT, AVAILABLE_AT)";
        const string KeyedColumns =
            "(ID, MESSAGE_TYPE, DESTINATION, PAYLOAD, CONTENT_TYPE, HEADERS, CORRELATION_ID, CAUSATION_ID, SCHEDULED_AT, AVAILABLE_AT, ORDERING_KEY, ORDERING_SEQ)";
        string Values(int i)
        {
            var due = $"COALESCE(:da{i}, {Now} + NUMTODSINTERVAL(NVL(:dl{i}, 0) / 1000, 'SECOND'))";
            var ordering = keyIndexes is null ? string.Empty
                : keyIndexes[i] < 0 ? ", NULL, NULL"
                : $", v_k{keyIndexes[i]}, v_b{keyIndexes[i]} + :os{i}";

            // An empty payload binds as NULL in Oracle; store an empty BLOB instead.
            return $"VALUES (:id{i}, :mt{i}, :de{i}, NVL(:pl{i}, EMPTY_BLOB()), :ct{i}, :hd{i}, :co{i}, :ca{i}, {due}, {due}{ordering})";
        }

        var columns = keyIndexes is null ? Columns : KeyedColumns;
        if (count == 1)
        {
            return $"INSERT INTO {Table} {columns} {Values(start)}";
        }

        var sql = new StringBuilder("INSERT ALL");
        for (var i = start; i < start + count; i++)
        {
            sql.Append('\n').Append("  INTO ").Append(Table).Append(' ').Append(columns).Append(' ').Append(Values(i));
        }

        return sql.Append("\nSELECT 1 FROM DUAL").ToString();
    }

    /// <summary>
    /// ADR 0003 batch variant. The IDs and lock tokens arrive as two strings of 32 hex digits per item, in the canonical order the
    /// store chose. Each row is still guarded by its own token, and <c>:updated</c> returns one digit per item: 1 if it changed.
    /// </summary>
    private static string GuardedBatch(string table, string set) =>
        $"""
        DECLARE
            TYPE t_raw IS TABLE OF RAW(16) INDEX BY PLS_INTEGER;
            v_ids  t_raw;
            v_toks t_raw;
            v_n    PLS_INTEGER := LENGTH(:ids) / {HexPerId};
            v_now  TIMESTAMP(6) := {Now};
            v_done VARCHAR2(1000);
        BEGIN
            FOR i IN 1 .. v_n LOOP
                v_ids(i)  := HEXTORAW(SUBSTR(:ids, (i - 1) * {HexPerId} + 1, {HexPerId}));
                v_toks(i) := HEXTORAW(SUBSTR(:tokens, (i - 1) * {HexPerId} + 1, {HexPerId}));
            END LOOP;
            FORALL i IN 1 .. v_n
                UPDATE {table} SET {set} WHERE ID = v_ids(i) AND LOCK_TOKEN = v_toks(i);
            FOR i IN 1 .. v_n LOOP
                v_done := v_done || TO_CHAR(SQL%BULK_ROWCOUNT(i));
            END LOOP;
            :updated := v_done;
        END;
        """;

    /// <summary>
    /// The claim cursor: due pending and leased rows in AVAILABLE_AT order, hinted to the claim index so a large table is never
    /// scanned and sorted. Oracle ignores a hint whose index does not exist, so a dropped index slows the claim but cannot break it.
    /// </summary>
    internal string ClaimCandidates(string now) =>
        $"SELECT {Hint("INDEX", ClaimIndexName)} ROWID, ID, NVL(DBMS_LOB.GETLENGTH(PAYLOAD), 0) FROM {Table} t " +
        $"WHERE {ClaimKey} <= {now} AND {HeadCheck("t")} ORDER BY {ClaimKey} FOR UPDATE SKIP LOCKED";

    /// <summary>
    /// ADR 0007 head check for the row aliased <paramref name="alias"/>: true for a row without a key, and for a keyed row only while
    /// no row of its key with a lower sequence is pending or leased (due or not). The subquery is one probe of the ordering index,
    /// kept as a per-row filter (NO_UNNEST) so the claim still streams rows in claim index order. Its unqualified columns are those
    /// of its own alias <c>e</c>. It only reads, so <c>FOR UPDATE SKIP LOCKED</c> does not apply to it: it sees the committed rows of
    /// the statement's read snapshot, including rows other sessions have locked.
    /// </summary>
    internal string HeadCheck(string alias) =>
        $"({alias}.ORDERING_KEY IS NULL OR NOT EXISTS (SELECT {Hint("NO_UNNEST INDEX", "e", OrderingIndexName)} 1 FROM {Table} e " +
        $"WHERE {OrderingKeyKey} = {alias}.ORDERING_KEY AND {OrderingSeqKey} < {alias}.ORDERING_SEQ))";

    /// <summary>True while the key row aliased <paramref name="alias"/> has no pending or leased message (one ordering index probe).</summary>
    internal string NoOpenMessage(string alias) =>
        $"NOT EXISTS (SELECT {Hint("NO_UNNEST INDEX", "e", OrderingIndexName)} 1 FROM {Table} e WHERE {OrderingKeyKey} = {alias}.ORDERING_KEY)";

    /// <summary>
    /// The idle key cleanup cursor (ADR 0007): keys last used before <paramref name="cutoff"/> with no pending or leased message,
    /// oldest first, hinted to the key table's idle index.
    /// </summary>
    internal string IdleKeyCandidates(string cutoff) =>
        $"SELECT {Hint("INDEX", "k", KeysIdleIndexName)} ROWID FROM {KeysTable} k WHERE UPDATED_AT < {cutoff} AND {NoOpenMessage("k")} " +
        "ORDER BY UPDATED_AT FOR UPDATE SKIP LOCKED";

    /// <summary>The retention cleanup cursor: delivered rows older than <paramref name="cutoff"/>, oldest first.</summary>
    internal string CleanupCandidates(string cutoff) =>
        $"SELECT {Hint("INDEX", CleanupIndexName)} ROWID FROM {Table} t WHERE {CleanupKey} < {cutoff} " +
        $"ORDER BY {CleanupKey} FOR UPDATE SKIP LOCKED";

    /// <summary>The dead-letter requeue cursor, oldest first.</summary>
    internal string DeadCandidates(bool filterByType) =>
        $"SELECT {Hint("INDEX", DeadIndexName)} ROWID FROM {Table} t WHERE {DeadKey} IS NOT NULL" +
        (filterByType ? " AND MESSAGE_TYPE = :message_type" : string.Empty) +
        $" ORDER BY {DeadKey} FOR UPDATE SKIP LOCKED";

    /// <summary>An optimizer hint for table alias <c>t</c>. Index names are upper-case letters, digits and underscores.</summary>
    private static string Hint(string hint, string index) => Hint(hint, "t", index);

    /// <summary>An optimizer hint for table alias <paramref name="alias"/>; <paramref name="hint"/> may start with argument-less hints.</summary>
    private static string Hint(string hint, string alias, string index) => $"/*+ {hint}({alias} {index}) */";

    private string RequeueMany(string table, bool filterByType) =>
        $"""
        DECLARE
            TYPE t_rowids IS TABLE OF ROWID INDEX BY PLS_INTEGER;
            v_rowids t_rowids;
            v_now    TIMESTAMP(6) := {Now};
            CURSOR c_dead IS
                {DeadCandidates(filterByType)};
        BEGIN
            OPEN c_dead;
            FETCH c_dead BULK COLLECT INTO v_rowids LIMIT :max_count;
            CLOSE c_dead;
            FORALL i IN 1 .. v_rowids.COUNT
                UPDATE {table}
                   SET STATUS = 0, AVAILABLE_AT = v_now, ATTEMPT_COUNT = 0, DEAD_LETTERED_AT = NULL, LOCK_TOKEN = NULL
                 WHERE ROWID = v_rowids(i) AND STATUS = 3;
            :affected := SQL%ROWCOUNT;
        END;
        """;

    /// <summary>
    /// Builds <c>prefix + table + suffix</c>, shortened deterministically with a hash of the full table name when it would exceed
    /// Oracle's 128-byte identifier limit, so the names of two indexes can never collide.
    /// </summary>
    private static string BoundedName(string prefix, string table, string suffix)
    {
        var name = prefix + table + suffix;
        if (name.Length <= MaxIdentifierLength)
        {
            return name;
        }

        var hash = "_" + Fnv1a(table).ToString("X8", CultureInfo.InvariantCulture);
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

    /// <summary>The executable block: from <c>DECLARE</c> to the final <c>END;</c>, without the SQL*Plus terminator.</summary>
    private static string ToExecutableBlock(string script)
    {
        var text = script.Replace("\r\n", "\n", StringComparison.Ordinal);
        var start = text.IndexOf("\nDECLARE", StringComparison.Ordinal);
        var end = text.LastIndexOf("END;", StringComparison.Ordinal);
        if (start < 0 || end < start)
        {
            throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' is not a single PL/SQL block.");
        }

        return text[(start + 1)..(end + "END;".Length)];
    }

    private static string LoadScript()
    {
        using var stream = typeof(OracleOutboxSql).Assembly.GetManifestResourceStream(ScriptResourceName)
            ?? throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' is missing from {typeof(OracleOutboxSql).Assembly.GetName().Name}.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
