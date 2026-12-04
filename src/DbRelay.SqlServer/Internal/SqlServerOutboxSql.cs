using System.Globalization;
using System.Text;
using DbRelay.Storage;

namespace DbRelay.SqlServer.Internal;

/// <summary>
/// The fixed SQL statements for one configured outbox table. Identifiers are validated by <see cref="Storage.SqlIdentifier"/>
/// before they reach this class and are always bracket-quoted; every value is a parameter.
/// </summary>
/// <remarks>
/// <para>
/// Times: every statement captures the database clock once into <c>@_now</c>, truncated to whole milliseconds. Columns are
/// <c>datetime2(3)</c>, and converting <c>SYSUTCDATETIME()</c> to <c>datetime2(3)</c> would round, which could store a value up
/// to 0.5 ms in the future (a zero-delay retry would then not be claimable immediately). Truncating keeps every stored
/// "now" at or before the real time.
/// </para>
/// <para>
/// Intervals are passed as <c>bigint</c> milliseconds and applied as seconds plus remaining milliseconds, because
/// <c>DATEADD</c> takes an <c>int</c> (a millisecond <c>int</c> overflows after 24.8 days; delays can be up to 3650 days).
/// </para>
/// <para>
/// Filtered indexes are only matched when the query states the filter with literals, so the status predicates below are
/// literals (<c>[status] IN (0, 1)</c>, <c>[status] = 2</c>, <c>[status] = 3</c>), never parameters.
/// </para>
/// <para>
/// Claim and bulk requeue run in two phases inside one batch and one short transaction: an
/// <c>INSERT @table SELECT TOP (n) [sequence] ... WITH (UPDLOCK, READPAST, ROWLOCK, INDEX(filtered)) ORDER BY ...</c> picks and
/// U-locks exactly n rows (the filtered index covers the predicate and <c>sequence</c> is its row locator, so this is an ordered
/// seek that stops after n rows), then an <c>UPDATE ... OUTPUT</c> joins those rows by clustered key. Measured on SQL Server 2022,
/// the single-statement form <c>WITH cte AS (SELECT TOP (n) ...) UPDATE cte</c> is compiled either as a clustered index scan plus
/// sort (without the index hint) or as a seek under an eager spool (Halloween protection, because the update changes the key of
/// the index being read). Both read and U-lock every due row before <c>TOP</c> applies: with a backlog, one claim would hold
/// locks on rows it does not return (concurrent claimers skip them) and could escalate to a table lock.
/// The second phase reads the outbox with <c>FORCESEEK</c> (so it is driven by the picked keys and never scans past rows locked
/// by an uncommitted enqueue) and <c>READPAST</c> (a picked row whose clustered row is locked by a late acknowledgement is
/// skipped instead of risking a deadlock); its <c>WHERE</c> re-checks the claim predicate.
/// The retention delete has no Halloween problem and stays a single <c>DELETE</c> through a CTE. <c>INDEX(...)</c> hints pin
/// the access path the locking design relies on.
/// </para>
/// <para>
/// Per-key ordering (ADR 0007). A keyed row is claimable only if no row with the same key and a lower <c>ordering_seq</c> is
/// Pending or Processing (the head check, an anti-join seek on the filtered <c>ix_{table}_ordering</c>). The head check reads
/// with <c>READCOMMITTEDLOCK</c>, never <c>READPAST</c> or <c>NOLOCK</c>: an earlier row that is being changed must be waited
/// for and read in its committed state, because skipping it would treat the key as free. With READ_COMMITTED_SNAPSHOT ON the
/// hint also replaces the versioned read, so the check sees the latest committed state in both database modes.
/// The rows behind a key's first message are still due, so phase 1 walks past them. A locking read rejects rows only after
/// it has locked them, and keeps the lock: measured with 6,000 waiting rows of one key, an <c>UPDLOCK</c> scan followed by the
/// head check held 6,010 U locks and escalated to an X lock on the whole table. Phase 1 therefore reads candidates without
/// keeping locks (<c>c</c>: the claim index; <c>r</c>: an explicit clustered seek for the key and sequence, because a key
/// lookup in a prefetching nested loop keeps its S locks to the end of the statement), applies the head check, and only then
/// U-locks the claim-index key of each surviving row (<c>l</c>: <c>UPDLOCK, READPAST</c>, which also re-checks the claim
/// predicate). Measured with the same backlog: 10 U locks for a claim of 10, and no escalation attempt. The <c>LOOP</c> join
/// hints fix that join order. A row can move ahead of the scan between <c>c</c> and <c>l</c> and be read twice, so
/// <c>@_claimed</c> ignores duplicate keys. While no keyed row is Pending or Processing, phase 1 keeps the single-index form
/// above, which costs a third as much; phase 2 repeats the head check, so it alone decides what is claimed.
/// </para>
/// <para>
/// Keyed inserts lock each key's row in <c>{table}_keys</c> in ordinal order, in the insert's transaction, and reserve the
/// key's next sequence numbers: an <c>UPDATE</c>, and for a new key an <c>INSERT</c> into a primary key with
/// <c>IGNORE_DUP_KEY = ON</c> (see the create script), so the first use of a key by two transactions at once never fails with a
/// duplicate key error and never takes key-range locks.
/// </para>
/// </remarks>
internal sealed class SqlServerOutboxSql
{
    /// <summary>Parameters per inserted row. 200 rows use 2000 of SQL Server's 2100 parameters per request.</summary>
    internal const int InsertParametersPerRow = 10;

    /// <summary>The maximum number of rows inserted by one statement.</summary>
    internal const int MaxInsertRowsPerStatement = 200;

    /// <summary>
    /// The maximum number of rows inserted by one keyed statement (ADR 0007). Each row has <see cref="InsertParametersPerRow"/>
    /// parameters and each distinct key one more, so even with a different key on every row 190 rows use 2090 parameters.
    /// </summary>
    internal const int MaxKeyedInsertRowsPerStatement = 190;

    /// <summary>The maximum number of keys locked by one statement before a multi-statement keyed insert.</summary>
    internal const int MaxKeysPerLockStatement = 1000;

    /// <summary>How many times one key's upsert loop may run before it gives up (review KO-02; see <c>AppendKeyUpsert</c>).</summary>
    internal const int MaxKeyUpsertPasses = 5;

    /// <summary>
    /// The error a keyed enqueue raises when it cannot reserve its key's sequence numbers, which happens only under SNAPSHOT
    /// isolation. The transaction should be retried.
    /// </summary>
    internal const int KeyReservationConflictError = 51001;

    /// <summary>Rows changed by one bulk delete/requeue statement; keeps each statement well below the 5000-lock escalation threshold.</summary>
    internal const int MaxRowsPerBulkStatement = 1000;

    internal const string ScriptResourceName = "DbRelay.SqlServer.Scripts.001_create_outbox.sql";

    private const string Now =
        "DECLARE @_sys datetime2(7) = SYSUTCDATETIME();\n" +
        "DECLARE @_now datetime2(3) = DATEADD(nanosecond, -(DATEPART(nanosecond, @_sys) % 1000000), @_sys);\n";

    /// <summary>The start of <see cref="Claim"/>: session options for this batch, the database clock, <c>@_claimed</c> and the transaction.</summary>
    internal const string ClaimPrologue =
        "SET NOCOUNT ON;\n" +
        "SET XACT_ABORT ON;\n" + Now +
        "DECLARE @_claimed TABLE ([sequence] bigint NOT NULL PRIMARY KEY WITH (IGNORE_DUP_KEY = ON));\n" +
        "BEGIN TRANSACTION;\n";

    /// <summary>The columns read into <see cref="OutboxMessageDetails"/>, in reader ordinal order.</summary>
    private static readonly string[] DetailColumns =
    [
        "id", "message_type", "destination", "payload", "content_type", "headers", "correlation_id", "causation_id", "status",
        "attempt_count", "created_at", "scheduled_at", "available_at", "last_attempt_at", "delivered_at", "dead_lettered_at",
        "last_error", "locked_by", "ordering_key", "ordering_seq",
    ];

    private static readonly Lazy<string> ScriptTemplate = new(LoadScriptTemplate);

    private readonly string[] _insertByRowCount = new string[MaxInsertRowsPerStatement + 1];
    private readonly string[] _keyedInsertByRowCount = new string[MaxKeyedInsertRowsPerStatement + 1];
    private readonly string[] _queryByFilters = new string[32];
    private readonly string _detailColumnsOfM;

    public SqlServerOutboxSql(string schema, string table)
    {
        Schema = schema;
        Table = table;
        QualifiedTable = $"[{schema}].[{table}]";
        KeysTable = $"[{schema}].[{table}_keys]";
        var t = QualifiedTable;
        var columns = string.Join(", ", DetailColumns.Select(c => $"[{c}]"));

        SelectById = $"SELECT {columns} FROM {t} WHERE [id] = @id;";

        // Two phases in one batch and one short transaction (see the class remarks): pick and U-lock exactly @batch_size rows
        // through an ordered seek of the filtered index, then update those rows by clustered key.
        // ADR 0007: when any keyed row is Pending or Processing, phase 1 reads candidates without keeping locks (c, r), applies the
        // head check, and U-locks only the claim-index keys of the rows that pass (l), so rows held back by an earlier message of
        // their key are never locked. Otherwise (no keyed rows, so no head check can fail) it is the single-index statement that
        // shipped before ordering keys, at its old cost: measured on SQL Server 2022 Express, 20,000 rows, claim of 100, phase 1
        // took 0.4-0.5 ms that way and 1.2-1.6 ms in the keyed form. The choice needs no precision: phase 2 repeats the head check,
        // so a keyed row committed after the EXISTS seek is at worst picked in a batch of at most @batch_size rows and then not
        // claimed. The EXISTS uses READPAST so it never waits for an enqueuing transaction.
        ClaimPhase2 =
            // CR-18 payload budget: keep a picked row only if the payloads before it total less than @max_payload_bytes (so the
            // first row is always kept). The windowed trim runs only when the total reaches the budget, so the common case costs
            // one aggregate over the picked rows' clustered seeks (measured +0.2-0.8 ms per claim of 100; ungated it was +2.2 ms).
            // Trimmed rows stay U-locked until this short transaction commits and are not updated. The reads use READPAST, like phase
            // 2: without it, a read waiting (S) on a clustered row X-locked by a concurrent acknowledgement deadlocked with that
            // update waiting (X) on the claim-index key this claim holds (measured under READ COMMITTED). A skipped row is either
            // skipped by phase 2 as well or claimed uncounted, so under contention the budget is approximate (it is a memory bound).
            "IF (SELECT SUM(CAST(DATALENGTH(m.[payload]) AS bigint))\n" +
            $"    FROM @_claimed AS k INNER JOIN {t} AS m WITH (FORCESEEK, READPAST) ON m.[sequence] = k.[sequence]) >= @max_payload_bytes\n" +
            "    DELETE c FROM @_claimed AS c INNER JOIN (\n" +
            "        SELECT k.[sequence], SUM(CAST(DATALENGTH(m.[payload]) AS bigint)) OVER (ORDER BY m.[available_at], k.[sequence] ROWS UNBOUNDED PRECEDING)\n" +
            "               - DATALENGTH(m.[payload]) AS [before]\n" +
            $"        FROM @_claimed AS k INNER JOIN {t} AS m WITH (FORCESEEK, READPAST) ON m.[sequence] = k.[sequence]\n" +
            "    ) AS b ON b.[sequence] = c.[sequence]\n" +
            "    WHERE b.[before] >= @max_payload_bytes;\n" +
            "UPDATE m\n" +
            "SET [status] = 1, [lock_token] = @lock_token, [locked_by] = @worker_id, [attempt_count] = m.[attempt_count] + 1,\n" +
            "    [last_attempt_at] = @_now, [available_at] = " + AddMilliseconds("@_now", "@lease_ms") + "\n" +
            "OUTPUT " + string.Join(", ", DetailColumns.Select(c => $"inserted.[{c}]")) + ", deleted.[available_at], inserted.[sequence]\n" +
            $"FROM {t} AS m WITH (ROWLOCK, READPAST, FORCESEEK)\n" +
            "INNER JOIN @_claimed AS c ON c.[sequence] = m.[sequence]\n" +
            "WHERE m.[status] IN (0, 1) AND m.[available_at] <= @_now\n" +
            "    AND " + HeadCheck("m") + ";\n";

        Claim =
            ClaimPrologue +
            $"IF EXISTS (SELECT 1 FROM {t} WITH (READPAST, ROWLOCK, INDEX([ix_{table}_ordering])) WHERE [status] IN (0, 1) AND [ordering_key] IS NOT NULL)\n" +
            "    INSERT INTO @_claimed ([sequence])\n" +
            "    SELECT TOP (@batch_size) l.[sequence]\n" +
            $"    FROM {t} AS c WITH (READPAST, ROWLOCK, INDEX([ix_{table}_claim]))\n" +
            $"    INNER LOOP JOIN {t} AS r WITH (READPAST, ROWLOCK, FORCESEEK([pk_{table}]([sequence]))) ON r.[sequence] = c.[sequence]\n" +
            $"    INNER LOOP JOIN {t} AS l WITH (UPDLOCK, READPAST, ROWLOCK, INDEX([ix_{table}_claim]), FORCESEEK)\n" +
            "        ON l.[available_at] = c.[available_at] AND l.[sequence] = c.[sequence]\n" +
            "    WHERE c.[status] IN (0, 1) AND c.[available_at] <= @_now\n" +
            "        AND " + HeadCheck("r") + "\n" +
            "        AND l.[status] IN (0, 1) AND l.[available_at] <= @_now\n" +
            "    ORDER BY c.[available_at];\n" +
            "ELSE\n" +
            "    INSERT INTO @_claimed ([sequence])\n" +
            "    SELECT TOP (@batch_size) [sequence]\n" +
            $"    FROM {t} WITH (UPDLOCK, READPAST, ROWLOCK, INDEX([ix_{table}_claim]))\n" +
            "    WHERE [status] IN (0, 1) AND [available_at] <= @_now\n" +
            "    ORDER BY [available_at];\n" +
            ClaimPhase2 +
            "COMMIT TRANSACTION;";

        MarkDelivered = Guarded("[status] = 2, [delivered_at] = @_now, [lock_token] = NULL");
        ScheduleRetry = Guarded("[status] = 0, [available_at] = " + AddMilliseconds("@_now", "@delay_ms") + ", [last_error] = @error, [lock_token] = NULL");
        MarkDeadLettered = Guarded("[status] = 3, [dead_lettered_at] = @_now, [last_error] = @error, [lock_token] = NULL");
        Release = Guarded(
            "[status] = 0, [available_at] = @_now, [attempt_count] = CASE WHEN [attempt_count] > 0 THEN [attempt_count] - 1 ELSE 0 END, [lock_token] = NULL, [locked_by] = NULL");

        // ADR 0003 batch variants: a parameterized VALUES list joined on (id, lock_token), so each row stays guarded by its own token
        // and only changed rows are output. Measured on SQL Server 2022 (20,000-row table), per call:
        //   single-row UPDATE 88 us; XML + table variable 2,268 us for 1 item (rejected: fixed overhead made batching slower);
        //   VALUES 8 items 339 us; VALUES 64 items 13,523 us without FORCESEEK (scan) but 1,117 us with it.
        // Statements are generated for power-of-two bucket sizes up to 64 (6 cached plans per operation). Smaller batches are
        // padded by repeating the last item, which is harmless: a duplicate join row updates and outputs the target once.
        foreach (var bucket in BatchBuckets)
        {
            _markDeliveredBatch[bucket] = GuardedBatch("[status] = 2, [delivered_at] = @_now, [lock_token] = NULL", bucket);
            _releaseBatch[bucket] = GuardedBatch(
                "[status] = 0, [available_at] = @_now, [attempt_count] = CASE WHEN m.[attempt_count] > 0 THEN m.[attempt_count] - 1 ELSE 0 END, [lock_token] = NULL, [locked_by] = NULL",
                bucket);
        }

        DeleteDelivered =
            "SET NOCOUNT ON;\n" + Now +
            "WITH [expired] AS (\n" +
            "    SELECT TOP (@max_count) [sequence]\n" +
            $"    FROM {t} WITH (READPAST, ROWLOCK, INDEX([ix_{table}_delivered]))\n" +
            "    WHERE [status] = 2 AND [delivered_at] <= " + AddMilliseconds("@_now", "@older_than_ms") + "\n" +
            ")\n" +
            "DELETE FROM [expired];\n" +
            "SELECT @@ROWCOUNT;";

        // ADR 0007 key cleanup, in the claim's pattern: candidates are read without keeping locks (c, READCOMMITTEDLOCK and
        // READPAST, so a key an enqueuing transaction holds is skipped in both database modes and its rows are never waited for),
        // and only the picked key rows are locked and deleted (d, one primary-key seek per candidate: the LOOP join and the
        // FORCESEEK column list keep the optimizer from reading d through a range of the idle index, sorting and merge joining,
        // which locked every idle key in the range). The WHERE of d re-checks both conditions on the locked row with a locking read
        // of the outbox: a key enqueued after c read it has updated_at at or after @_now, so it is kept, and a Pending or Processing
        // row committed in between is seen.
        var idleCutoff = AddMilliseconds("@_now", "@older_than_ms");
        DeleteIdleKeys =
            "SET NOCOUNT ON;\n" + Now +
            "DELETE d\n" +
            "FROM (\n" +
            "    SELECT TOP (@max_count) c.[ordering_key]\n" +
            $"    FROM {KeysTable} AS c WITH (READCOMMITTEDLOCK, READPAST, ROWLOCK, INDEX([ix_{table}_keys_idle]))\n" +
            $"    WHERE c.[updated_at] < {idleCutoff}\n" +
            "        AND " + NoPendingRowOfKey("c") + "\n" +
            "    ORDER BY c.[updated_at]\n" +
            ") AS p\n" +
            $"INNER LOOP JOIN {KeysTable} AS d WITH (ROWLOCK, READPAST, FORCESEEK([pk_{table}_keys]([ordering_key]))) ON d.[ordering_key] = p.[ordering_key]\n" +
            $"WHERE d.[updated_at] < {idleCutoff}\n" +
            "    AND " + NoPendingRowOfKey("d") + ";\n" +
            "SELECT @@ROWCOUNT;";

        Requeue =
            "SET NOCOUNT ON;\n" + Now +
            $"UPDATE {t} SET [status] = 0, [available_at] = @_now, [attempt_count] = 0, [dead_lettered_at] = NULL, [lock_token] = NULL\n" +
            "WHERE [id] = @id AND [status] = 3;\n" +
            "SELECT @@ROWCOUNT;";

        RequeueDeadLettered = BulkRequeue(typeFilter: false);
        RequeueDeadLetteredOfType = BulkRequeue(typeFilter: true);

        Statistics =
            "SET NOCOUNT ON;\n" + Now +
            "SELECT\n" +
            $"    (SELECT COUNT_BIG(*) FROM {t} WITH (READPAST) WHERE [status] = 0),\n" +
            $"    (SELECT COUNT_BIG(*) FROM {t} WITH (READPAST) WHERE [status] = 1),\n" +
            $"    (SELECT COUNT_BIG(*) FROM {t} WITH (READPAST) WHERE [status] = 2),\n" +
            $"    (SELECT COUNT_BIG(*) FROM {t} WITH (READPAST) WHERE [status] = 3),\n" +
            $"    DATEDIFF_BIG(millisecond, (SELECT MIN([available_at]) FROM {t} WITH (READPAST) WHERE [status] IN (0, 1) AND [available_at] <= @_now), @_now);";

        // ADR 0008: due messages per destination, oldest first, skipping locked rows as the statistics query does.
        DestinationBacklog =
            "SET NOCOUNT ON;\n" + Now +
            "SELECT TOP (@max_destinations) [destination], COUNT_BIG(*), DATEDIFF_BIG(millisecond, MIN([available_at]), @_now)\n" +
            $"FROM {t} WITH (READPAST) WHERE [status] IN (0, 1) AND [available_at] <= @_now\n" +
            "GROUP BY [destination] ORDER BY MIN([available_at]);";

        HealthCheck = $"SELECT TOP (0) [sequence] FROM {t};";

        _detailColumnsOfM = string.Join(", ", DetailColumns.Select(c => $"m.[{c}]"));
        CreateScript = ScriptTemplate.Value.Replace("{{schema}}", schema, StringComparison.Ordinal).Replace("{{table}}", table, StringComparison.Ordinal);
        CreateScriptBatches = SplitBatches(CreateScript);
        SchemaLockResource = $"DbRelay.SqlServer:schema:{schema}";
    }

    public string Schema { get; }

    public string Table { get; }

    public string QualifiedTable { get; }

    /// <summary>The quoted ordering key table, <c>[schema].[{table}_keys]</c> (ADR 0007).</summary>
    public string KeysTable { get; }

    public string SelectById { get; }

    /// <summary>Deletes up to <c>@max_count</c> idle key rows (parameter <c>@older_than_ms</c>, negative) and returns the count.</summary>
    public string DeleteIdleKeys { get; }

    public string Claim { get; }

    /// <summary>
    /// The part of <see cref="Claim"/> after phase 1: the payload budget and the re-checking update of the rows in <c>@_claimed</c>
    /// (which repeats the ADR 0007 head check), without the final commit. Exposed so tests can drive it with chosen rows.
    /// </summary>
    internal string ClaimPhase2 { get; }

    public string MarkDelivered { get; }

    public string ScheduleRetry { get; }

    public string MarkDeadLettered { get; }

    public string Release { get; }

    /// <summary>The largest number of items in one batch statement; larger batches are split into chunks.</summary>
    internal const int MaxBatchStatementItems = 64;

    private static readonly int[] BatchBuckets = [2, 4, 8, 16, 32, MaxBatchStatementItems];

    private readonly Dictionary<int, string> _markDeliveredBatch = [];
    private readonly Dictionary<int, string> _releaseBatch = [];

    /// <summary>The smallest bucket size that holds <paramref name="count"/> items (2 to 64).</summary>
    internal static int BucketFor(int count)
    {
        foreach (var bucket in BatchBuckets)
        {
            if (bucket >= count)
            {
                return bucket;
            }
        }

        throw new ArgumentOutOfRangeException(nameof(count), count, $"At most {MaxBatchStatementItems} items per batch statement.");
    }

    public string GetMarkDeliveredBatch(int bucket) => _markDeliveredBatch[bucket];

    public string GetReleaseBatch(int bucket) => _releaseBatch[bucket];

    public string DeleteDelivered { get; }

    public string Requeue { get; }

    public string RequeueDeadLettered { get; }

    public string RequeueDeadLetteredOfType { get; }

    public string Statistics { get; }

    public string DestinationBacklog { get; }

    public string HealthCheck { get; }

    public string CreateScript { get; }

    public IReadOnlyList<string> CreateScriptBatches { get; }

    public string SchemaLockResource { get; }

    /// <summary>
    /// Returns the admin query for the given combination of filters (parameters <c>@status</c>, <c>@message_type</c>,
    /// <c>@created_after</c>, <c>@created_before</c>, <c>@skip</c>, <c>@take</c>).
    /// </summary>
    /// <remarks>
    /// Paging sorts only the narrow keys (<c>created_at</c>, <c>sequence</c>), then fetches the page's full rows by clustered key
    /// in that order. Sorting the full rows directly would request a memory grant sized for the <c>varbinary(max)</c> and
    /// <c>nvarchar(max)</c> columns; on SQL Server Express that grant waited on RESOURCE_SEMAPHORE for about 25 seconds.
    /// </remarks>
    public string GetQuery(bool status, bool messageType, bool createdAfter, bool createdBefore, bool destination = false)
    {
        var key = (status ? 1 : 0) | (messageType ? 2 : 0) | (createdAfter ? 4 : 0) | (createdBefore ? 8 : 0) | (destination ? 16 : 0);
        var cached = Volatile.Read(ref _queryByFilters[key]);
        if (cached is not null)
        {
            return cached;
        }

        var conditions = new List<string>(4);
        if (status)
        {
            conditions.Add("[status] = @status");
        }

        if (messageType)
        {
            conditions.Add("[message_type] = @message_type");
        }

        if (createdAfter)
        {
            conditions.Add("[created_at] >= @created_after");
        }

        if (createdBefore)
        {
            conditions.Add("[created_at] < @created_before");
        }

        if (destination)
        {
            conditions.Add("[destination] = @destination"); // ADR 0008
        }

        var where = conditions.Count == 0 ? string.Empty : "\n    WHERE " + string.Join(" AND ", conditions);
        var sql =
            $"SELECT {_detailColumnsOfM}\n" +
            "FROM (\n" +
            $"    SELECT [sequence], [created_at] FROM {QualifiedTable}{where}\n" +
            "    ORDER BY [created_at], [sequence] OFFSET @skip ROWS FETCH NEXT @take ROWS ONLY\n" +
            ") AS k\n" +
            $"INNER LOOP JOIN {QualifiedTable} AS m ON m.[sequence] = k.[sequence]\n" +
            "ORDER BY k.[created_at], k.[sequence];";
        Volatile.Write(ref _queryByFilters[key], sql);
        return sql;
    }

    /// <summary>Returns the INSERT statement for <paramref name="rowCount"/> rows (1 to <see cref="MaxInsertRowsPerStatement"/>).</summary>
    public string GetInsert(int rowCount)
    {
        var cached = Volatile.Read(ref _insertByRowCount[rowCount]);
        if (cached is not null)
        {
            return cached;
        }

        var sql = BuildInsert(rowCount);
        Volatile.Write(ref _insertByRowCount[rowCount], sql);
        return sql;
    }

    /// <summary>
    /// Returns the keyed INSERT for one chunk (ADR 0007): it locks and advances each key of <paramref name="layout"/> in ordinal
    /// order, then inserts the rows with their sequence numbers. Parameters: those of <see cref="GetInsert"/> for
    /// <see cref="KeyedLayout.RowCount"/> rows, plus <c>@k0</c>, <c>@k1</c>, ... for <see cref="KeyedLayout.Keys"/>.
    /// The common layout (every row has the same key) is cached per row count; other layouts are built on demand.
    /// </summary>
    public string GetKeyedInsert(KeyedLayout layout)
    {
        ArgumentNullException.ThrowIfNull(layout);
        if (!layout.IsSingleKeyForAllRows)
        {
            return BuildKeyedInsert(layout);
        }

        var cached = Volatile.Read(ref _keyedInsertByRowCount[layout.RowCount]);
        if (cached is not null)
        {
            return cached;
        }

        var sql = BuildKeyedInsert(layout);
        Volatile.Write(ref _keyedInsertByRowCount[layout.RowCount], sql);
        return sql;
    }

    /// <summary>
    /// Returns a statement that locks <paramref name="keyCount"/> key rows (parameters <c>@k0</c>, <c>@k1</c>, ..., given in
    /// ordinal order), creating missing ones. Used before a keyed insert that needs several statements, so that every key of the
    /// call is locked in ordinal order before any row is inserted.
    /// </summary>
    public string BuildLockKeys(int keyCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(keyCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(keyCount, MaxKeysPerLockStatement);
        var sb = new StringBuilder(128 + (keyCount * 420));
        // No SET statements: this runs on the caller's connection, whose session options DbRelay must not change.
        sb.Append(Now).Append("DECLARE @_s bigint, @_pass int;\n");
        for (var g = 0; g < keyCount; g++)
        {
            AppendKeyUpsert(sb, "@k" + g.ToString(CultureInfo.InvariantCulture), "@_s", rows: 0);
        }

        return sb.ToString();
    }

    internal static string AddMilliseconds(string dateExpression, string millisecondsParameter) =>
        $"DATEADD(millisecond, CAST({millisecondsParameter} % 1000 AS int), DATEADD(second, CAST({millisecondsParameter} / 1000 AS int), {dateExpression}))";

    /// <summary>
    /// ADR 0007 head check for the row aliased <paramref name="alias"/>: true when it has no key, or when no row of its key with a
    /// lower sequence is Pending or Processing. A locking read (never READPAST or NOLOCK) of the filtered ordering index; the
    /// literal status and key predicates match the index filter.
    /// </summary>
    private string HeadCheck(string alias) =>
        $"({alias}.[ordering_key] IS NULL OR NOT EXISTS (\n" +
        $"        SELECT 1 FROM {QualifiedTable} AS e WITH (READCOMMITTEDLOCK, ROWLOCK, INDEX([ix_{Table}_ordering]), FORCESEEK)\n" +
        $"        WHERE e.[ordering_key] = {alias}.[ordering_key] AND e.[ordering_seq] < {alias}.[ordering_seq]\n" +
        "            AND e.[status] IN (0, 1) AND e.[ordering_key] IS NOT NULL))";

    /// <summary>True when no row of the key in <paramref name="alias"/> is Pending or Processing (a locking read, as in <see cref="HeadCheck"/>).</summary>
    private string NoPendingRowOfKey(string alias) =>
        "NOT EXISTS (\n" +
        $"        SELECT 1 FROM {QualifiedTable} AS m WITH (READCOMMITTEDLOCK, ROWLOCK, INDEX([ix_{Table}_ordering]), FORCESEEK)\n" +
        $"        WHERE m.[ordering_key] = {alias}.[ordering_key] AND m.[status] IN (0, 1) AND m.[ordering_key] IS NOT NULL)";

    /// <summary>
    /// Appends the upsert of the key in <paramref name="keyParameter"/>: it locks the key's row until the enqueuing transaction
    /// ends, adds <paramref name="rows"/> to <c>last_seq</c> and leaves the new <c>last_seq</c> in <paramref name="variable"/>.
    /// </summary>
    /// <remarks>
    /// <c>UPDATE</c> first: an existing key (the usual case) takes one statement, and its row lock queues concurrent transactions for
    /// the key, which then read the latest committed <c>last_seq</c>. A missing key is inserted. When another transaction inserted it
    /// first, the insert waits for that transaction and is then discarded by <c>IGNORE_DUP_KEY</c> (an informational message, not
    /// an error, so the caller's transaction is unaffected even with XACT_ABORT ON), and the loop runs the <c>UPDATE</c> again on
    /// the now-visible row. The loop also covers a key row deleted by the idle-key cleanup in between: the next insert succeeds.
    /// <para>
    /// The loop is bounded (review KO-02). Under <c>SNAPSHOT</c> isolation, a key row that another transaction created after this
    /// transaction's snapshot is invisible to the <c>UPDATE</c>, while the <c>INSERT</c> keeps being discarded, so without a bound
    /// the loop would spin, holding its locks, until the command timeout. After <see cref="MaxKeyUpsertPasses"/> passes it raises
    /// error <see cref="KeyReservationConflictError"/>, and the caller retries the transaction. Under locking or row-versioned
    /// READ COMMITTED it ends in at most two passes. Requires <c>@_pass int</c> to be declared.
    /// </para>
    /// </remarks>
    private void AppendKeyUpsert(StringBuilder sb, string keyParameter, string variable, int rows)
    {
        var n = rows.ToString(CultureInfo.InvariantCulture);
        sb.Append("SET ").Append(variable).Append(" = NULL;\n");
        sb.Append("SET @_pass = 0;\n");
        sb.Append("WHILE ").Append(variable).Append(" IS NULL\nBEGIN\n");
        sb.Append("    SET @_pass = @_pass + 1;\n");
        sb.Append("    IF @_pass > ").Append(MaxKeyUpsertPasses.ToString(CultureInfo.InvariantCulture)).Append("\n    BEGIN\n");
        sb.Append("        THROW ").Append(KeyReservationConflictError.ToString(CultureInfo.InvariantCulture))
          .Append(", N'DbRelay could not reserve ordering key sequence numbers: the key was created by another transaction after this ")
          .Append("transaction''s snapshot began (SNAPSHOT isolation). Retry the transaction.', 1;\n");
        sb.Append("    END;\n");
        sb.Append("    UPDATE ").Append(KeysTable).Append(" SET ").Append(variable).Append(" = [last_seq] = [last_seq] + ").Append(n)
          .Append(", [updated_at] = @_now WHERE [ordering_key] = ").Append(keyParameter).Append(";\n");
        sb.Append("    IF @@ROWCOUNT = 0\n    BEGIN\n");
        sb.Append("        INSERT INTO ").Append(KeysTable).Append(" ([ordering_key], [last_seq], [updated_at]) VALUES (")
          .Append(keyParameter).Append(", ").Append(n).Append(", @_now);\n");
        sb.Append("        IF @@ROWCOUNT = 1\n            SET ").Append(variable).Append(" = ").Append(n).Append(";\n");
        sb.Append("    END;\nEND;\n");
    }

    private string BuildKeyedInsert(KeyedLayout layout)
    {
        var rowCount = layout.RowCount;
        var keyCount = layout.Keys.Count;
        var sb = new StringBuilder(1024 + (keyCount * 520) + (rowCount * 110));
        // No SET statements: this runs on the caller's connection, whose session options DbRelay must not change.
        sb.Append(Now);
        sb.Append("DECLARE ");
        for (var g = 0; g < keyCount; g++)
        {
            sb.Append(g == 0 ? string.Empty : ", ").Append("@_s").Append(g.ToString(CultureInfo.InvariantCulture)).Append(" bigint");
        }

        sb.Append(", @_pass int;\n");
        for (var g = 0; g < keyCount; g++)
        {
            // Keys are in ordinal order, so concurrent calls lock shared keys in the same order. After the upsert, @_s{g} is the
            // last sequence number before this statement's rows of key g, which get @_s{g} + 1 to @_s{g} + n in list order.
            var index = g.ToString(CultureInfo.InvariantCulture);
            var rows = layout.KeyRowCounts[g].ToString(CultureInfo.InvariantCulture);
            AppendKeyUpsert(sb, "@k" + index, "@_s" + index, layout.KeyRowCounts[g]);
            sb.Append("SET @_s").Append(index).Append(" = @_s").Append(index).Append(" - ").Append(rows).Append(";\n");
        }

        var keyCase = new StringBuilder("CASE v.[g]");
        var seqCase = new StringBuilder("CASE v.[g]");
        for (var g = 0; g < keyCount; g++)
        {
            var index = g.ToString(CultureInfo.InvariantCulture);
            keyCase.Append(" WHEN ").Append(index).Append(" THEN @k").Append(index);
            seqCase.Append(" WHEN ").Append(index).Append(" THEN @_s").Append(index);
        }

        keyCase.Append(" END");
        seqCase.Append(" END + v.[p]");

        sb.Append("INSERT INTO ").Append(QualifiedTable)
          .Append(" ([id], [message_type], [destination], [payload], [content_type], [headers], [correlation_id], [causation_id], ")
          .Append("[status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])\n");
        sb.Append("SELECT v.[id], v.[mt], v.[de], v.[pl], v.[ct], v.[hd], v.[co], v.[ca], 0, 0, @_now, a.[at], a.[at],\n    ")
          .Append(keyCase).Append(",\n    ").Append(seqCase).Append("\nFROM (VALUES\n");
        for (var i = 0; i < rowCount; i++)
        {
            var suffix = i.ToString(CultureInfo.InvariantCulture);
            var group = layout.RowKey[i];
            sb.Append(i == 0 ? "    " : ",\n    ")
              .Append('(').Append(suffix)
              .Append(", ").Append(group < 0 ? "NULL" : group.ToString(CultureInfo.InvariantCulture))
              .Append(", ").Append(group < 0 ? "NULL" : layout.RowPosition[i].ToString(CultureInfo.InvariantCulture))
              .Append(", @id").Append(suffix)
              .Append(", @mt").Append(suffix)
              .Append(", @de").Append(suffix)
              .Append(", @pl").Append(suffix)
              .Append(", @ct").Append(suffix)
              .Append(", @hd").Append(suffix)
              .Append(", @co").Append(suffix)
              .Append(", @ca").Append(suffix)
              .Append(", @da").Append(suffix)
              .Append(", @dl").Append(suffix)
              .Append(')');
        }

        sb.Append("\n) AS v([n], [g], [p], [id], [mt], [de], [pl], [ct], [hd], [co], [ca], [da], [dl])\n");
        sb.Append("CROSS APPLY (SELECT COALESCE(v.[da], ").Append(AddMilliseconds("@_now", "v.[dl]")).Append(", @_now)) AS a([at]);");

        // No ORDER BY, as in BuildInsert: the sequence numbers come from the literals, not from the insertion order.
        return sb.ToString();
    }

    private string Guarded(string assignments) =>
        "SET NOCOUNT ON;\n" + Now +
        $"UPDATE {QualifiedTable} SET {assignments}\n" +
        "WHERE [id] = @id AND [lock_token] = @lock_token AND [status] = 1;\n" +
        "SELECT @@ROWCOUNT;";

    private string GuardedBatch(string assignments, int items) =>
        "SET NOCOUNT ON;\n" + Now +
        $"UPDATE m SET {assignments}\n" +
        "OUTPUT inserted.[id], deleted.[lock_token]\n" +
        $"FROM {QualifiedTable} AS m WITH (ROWLOCK, FORCESEEK)\n" +
        "INNER JOIN (VALUES " + string.Join(", ", Enumerable.Range(0, items).Select(i => $"(@i{i}, @t{i})")) + ") AS a([id], [token])\n" +
        "    ON a.[id] = m.[id] AND m.[lock_token] = a.[token]\n" +
        "WHERE m.[status] = 1;";

    private string BulkRequeue(bool typeFilter) =>
        "SET NOCOUNT ON;\n" +
        "SET XACT_ABORT ON;\n" + Now +
        "DECLARE @_picked TABLE ([sequence] bigint NOT NULL PRIMARY KEY);\n" +
        "DECLARE @_rows int;\n" +
        "BEGIN TRANSACTION;\n" +
        "INSERT INTO @_picked ([sequence])\n" +
        "SELECT TOP (@max_count) [sequence]\n" +
        $"FROM {QualifiedTable} WITH (UPDLOCK, READPAST, ROWLOCK, INDEX([ix_{Table}_dead_lettered]))\n" +
        "WHERE [status] = 3" + (typeFilter ? " AND [message_type] = @message_type" : string.Empty) + "\n" +
        "ORDER BY [dead_lettered_at], [sequence];\n" +
        "UPDATE m SET [status] = 0, [available_at] = @_now, [attempt_count] = 0, [dead_lettered_at] = NULL, [lock_token] = NULL\n" +
        $"FROM {QualifiedTable} AS m WITH (ROWLOCK, READPAST, FORCESEEK)\n" +
        "INNER JOIN @_picked AS p ON p.[sequence] = m.[sequence]\n" +
        "WHERE m.[status] = 3;\n" +
        "SET @_rows = @@ROWCOUNT;\n" +
        "COMMIT TRANSACTION;\n" +
        "SELECT @_rows;";

    private string BuildInsert(int rowCount)
    {
        var sb = new StringBuilder(512 + (rowCount * 96));
        // No SET statements: this runs on the caller's connection, whose session options DbRelay must not change.
        sb.Append(Now);
        sb.Append("INSERT INTO ").Append(QualifiedTable)
          .Append(" ([id], [message_type], [destination], [payload], [content_type], [headers], [correlation_id], [causation_id], ")
          .Append("[status], [attempt_count], [created_at], [scheduled_at], [available_at])\n");
        sb.Append("SELECT v.[id], v.[mt], v.[de], v.[pl], v.[ct], v.[hd], v.[co], v.[ca], 0, 0, @_now, a.[at], a.[at]\nFROM (VALUES\n");
        for (var i = 0; i < rowCount; i++)
        {
            sb.Append(i == 0 ? "    " : ",\n    ")
              .Append('(').Append(i)
              .Append(", @id").Append(i)
              .Append(", @mt").Append(i)
              .Append(", @de").Append(i)
              .Append(", @pl").Append(i)
              .Append(", @ct").Append(i)
              .Append(", @hd").Append(i)
              .Append(", @co").Append(i)
              .Append(", @ca").Append(i)
              .Append(", @da").Append(i)
              .Append(", @dl").Append(i)
              .Append(')');
        }

        sb.Append("\n) AS v([n], [id], [mt], [de], [pl], [ct], [hd], [co], [ca], [da], [dl])\n");
        sb.Append("CROSS APPLY (SELECT COALESCE(v.[da], ").Append(AddMilliseconds("@_now", "v.[dl]")).Append(", @_now)) AS a([at]);");

        // Deliberately no ORDER BY v.[n]: it adds a Sort whose memory grant (about 4 MB for 200 rows, sized for the max columns)
        // made enqueues inside callers' transactions wait on RESOURCE_SEMAPHORE under load. Without it, rows of one call share
        // created_at and their relative IDENTITY order is not guaranteed.
        return sb.ToString();
    }

    /// <summary>The distinct ordering keys of <paramref name="records"/>, in ordinal order.</summary>
    internal static string[] DistinctKeys(IReadOnlyList<OutboxRecord> records, int start, int count)
    {
        var keys = new List<string>();
        for (var i = 0; i < count; i++)
        {
            if (records[start + i].OrderingKey is { } key)
            {
                keys.Add(key);
            }
        }

        keys.Sort(StringComparer.Ordinal);
        var distinct = new List<string>(keys.Count);
        foreach (var key in keys)
        {
            if (distinct.Count == 0 || !string.Equals(distinct[^1], key, StringComparison.Ordinal))
            {
                distinct.Add(key);
            }
        }

        return [.. distinct];
    }

    /// <summary>The ordering keys of one keyed insert statement (ADR 0007): which key each row has and its position within it.</summary>
    internal sealed class KeyedLayout
    {
        private readonly int[] _keyRowCounts;
        private readonly int[] _rowKey;
        private readonly int[] _rowPosition;

        private KeyedLayout(string[] keys, int[] keyRowCounts, int[] rowKey, int[] rowPosition)
        {
            Keys = keys;
            _keyRowCounts = keyRowCounts;
            _rowKey = rowKey;
            _rowPosition = rowPosition;
        }

        /// <summary>The number of rows in the statement.</summary>
        public int RowCount => _rowKey.Length;

        /// <summary>The distinct keys, in ordinal order; key <c>g</c> is passed as <c>@k{g}</c>.</summary>
        public IReadOnlyList<string> Keys { get; }

        /// <summary>The number of rows of each key.</summary>
        public IReadOnlyList<int> KeyRowCounts => _keyRowCounts;

        /// <summary>For each row, the index of its key in <see cref="Keys"/>, or -1 when it has no key.</summary>
        public IReadOnlyList<int> RowKey => _rowKey;

        /// <summary>For each keyed row, its 1-based position among the statement's rows of that key, in list order; 0 otherwise.</summary>
        public IReadOnlyList<int> RowPosition => _rowPosition;

        /// <summary>True when every row has the same key (the layout <c>EnqueueAsync</c> and keyed <c>EnqueueManyAsync</c> produce).</summary>
        public bool IsSingleKeyForAllRows => Keys.Count == 1 && _keyRowCounts[0] == RowCount;

        /// <summary>Returns the layout of <paramref name="count"/> records from <paramref name="start"/>, or <see langword="null"/> when none has a key.</summary>
        public static KeyedLayout? Create(IReadOnlyList<OutboxRecord> records, int start, int count)
        {
            var keys = DistinctKeys(records, start, count);
            if (keys.Length == 0)
            {
                return null;
            }

            var index = new Dictionary<string, int>(keys.Length, StringComparer.Ordinal);
            for (var g = 0; g < keys.Length; g++)
            {
                index.Add(keys[g], g);
            }

            var keyRowCounts = new int[keys.Length];
            var rowKey = new int[count];
            var rowPosition = new int[count];
            for (var i = 0; i < count; i++)
            {
                if (records[start + i].OrderingKey is { } key)
                {
                    var g = index[key];
                    rowKey[i] = g;
                    rowPosition[i] = ++keyRowCounts[g];
                }
                else
                {
                    rowKey[i] = -1;
                }
            }

            return new KeyedLayout(keys, keyRowCounts, rowKey, rowPosition);
        }
    }

    private static string LoadScriptTemplate()
    {
        using var stream = typeof(SqlServerOutboxSql).Assembly.GetManifestResourceStream(ScriptResourceName)
            ?? throw new InvalidOperationException($"Embedded resource '{ScriptResourceName}' is missing from {typeof(SqlServerOutboxSql).Assembly.GetName().Name}.");
        using var reader = new StreamReader(stream, Encoding.UTF8);
        return reader.ReadToEnd().Replace("\r\n", "\n", StringComparison.Ordinal);
    }

    private static string[] SplitBatches(string script)
    {
        var batches = new List<string>();
        var current = new StringBuilder();
        foreach (var line in script.Split('\n'))
        {
            if (line.Trim().Equals("GO", StringComparison.OrdinalIgnoreCase))
            {
                AddBatch(batches, current);
                continue;
            }

            current.Append(line).Append('\n');
        }

        AddBatch(batches, current);
        return [.. batches];

        static void AddBatch(List<string> batches, StringBuilder current)
        {
            var text = current.ToString();
            current.Clear();
            var hasCode = text.Split('\n').Any(l => l.Trim().Length > 0 && !l.TrimStart().StartsWith("--", StringComparison.Ordinal));
            if (hasCode)
            {
                batches.Add(text.Trim());
            }
        }
    }
}
