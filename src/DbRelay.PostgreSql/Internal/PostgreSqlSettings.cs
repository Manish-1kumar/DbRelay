using System.Globalization;
using DbRelay.Storage;

namespace DbRelay.PostgreSql.Internal;

/// <summary>
/// Validated, immutable provider settings and the SQL text derived from them. Identifiers are validated with
/// <see cref="SqlIdentifier"/> and always quoted; every value is a parameter.
/// </summary>
internal sealed class PostgreSqlSettings
{
    internal const string ScriptResourceName = "DbRelay.PostgreSql.Scripts.001_create_outbox.sql";
    private const int MaxIdentifierLength = 63;
    private const string ReservedTableName = "schema_version";
    private readonly string _queryPageHead;
    private readonly string _queryPageTail;

    /// <summary>Columns read into <see cref="OutboxMessageDetails"/>, in ordinal order (see <c>PostgreSqlOutboxStore.ReadDetails</c>).</summary>
    private static readonly string[] DetailColumns =
    [
        "id", "message_type", "destination", "payload", "content_type", "headers", "correlation_id", "causation_id", "status",
        "attempt_count", "created_at", "scheduled_at", "available_at", "locked_by", "last_attempt_at", "delivered_at",
        "dead_lettered_at", "last_error", "ordering_key", "ordering_seq",
    ];

    private PostgreSqlSettings(string schema, string tableName, TimeSpan commandTimeout)
    {
        Schema = schema;
        TableName = tableName;
        CommandTimeoutSeconds = (int)Math.Ceiling(commandTimeout.TotalSeconds);
        ClaimIndexName = IndexName(tableName, "claim");
        CleanupIndexName = IndexName(tableName, "cleanup");
        DeadIndexName = IndexName(tableName, "dead");
        OrderingIndexName = IndexName(tableName, "ordering");
        StatusConstraintName = BoundedName("ck_", tableName, "_status");
        KeysTableName = BoundedName(string.Empty, tableName, "_keys");
        KeysIdleIndexName = BoundedName("ix_", tableName, "_keys_idle");

        var table = Quote(schema) + "." + Quote(tableName);
        Table = table;
        var keys = Quote(schema) + "." + Quote(KeysTableName);
        var columns = string.Join(", ", DetailColumns);
        var claimedColumns = string.Join(", ", DetailColumns.Select(c => "m." + c));

        CreateScript = LoadScript()
            .Replace("{{schema}}", schema, StringComparison.Ordinal)
            .Replace("{{table}}", tableName, StringComparison.Ordinal)
            .Replace("{{ck_status}}", StatusConstraintName, StringComparison.Ordinal)
            .Replace("{{ix_claim}}", ClaimIndexName, StringComparison.Ordinal)
            .Replace("{{ix_cleanup}}", CleanupIndexName, StringComparison.Ordinal)
            .Replace("{{ix_dead}}", DeadIndexName, StringComparison.Ordinal)
            .Replace("{{ix_ordering}}", OrderingIndexName, StringComparison.Ordinal)
            .Replace("{{keys}}", KeysTableName, StringComparison.Ordinal)
            .Replace("{{ix_keys_idle}}", KeysIdleIndexName, StringComparison.Ordinal);

        // $9 (deliver_at) and $10 (delay) are both typed parameters; now() is the transaction start time, so both columns get
        // the same value.
        InsertSql =
            $"INSERT INTO {table} (id, message_type, destination, payload, content_type, headers, correlation_id, causation_id, " +
            "status, attempt_count, scheduled_at, available_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 0, " +
            "COALESCE($9, now() + COALESCE($10, interval '0')), COALESCE($9, now() + COALESCE($10, interval '0')))";

        // Several rows: one statement over parallel arrays instead of one command per row. Same column expressions as InsertSql;
        // unnest keeps the array order, so rows are inserted in the order given.
        InsertManySql =
            $"""
            INSERT INTO {table} (id, message_type, destination, payload, content_type, headers, correlation_id, causation_id,
                status, attempt_count, scheduled_at, available_at)
            SELECT u.id, u.message_type, u.destination, u.payload, u.content_type, u.headers, u.correlation_id, u.causation_id, 0, 0,
                COALESCE(u.deliver_at, now() + COALESCE(u.delay, interval '0')), COALESCE(u.deliver_at, now() + COALESCE(u.delay, interval '0'))
            FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bytea[], $5::text[], $6::jsonb[], $7::text[], $8::text[],
                $9::timestamptz[], $10::interval[])
                AS u(id, message_type, destination, payload, content_type, headers, correlation_id, causation_id, deliver_at, delay)
            """;

        // ADR 0007: rows with an ordering key, in one statement (so it is atomic even without a caller transaction).
        // "locked" upserts each key's row in a fixed (sorted) order: the row lock lasts until the inserting transaction ends, so
        // concurrent transactions for one key queue up, and ON CONFLICT DO UPDATE reads the latest committed last_seq after the
        // wait. Each row then gets last_seq - n + its position among the call's rows for that key, so the sequence follows list
        // order within a call and commit order across calls. Rows without a key get NULL key and sequence.
        InsertKeyedSql =
            $"""
            WITH input AS (
                SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bytea[], $5::text[], $6::jsonb[], $7::text[], $8::text[],
                    $9::timestamptz[], $10::interval[], $11::text[]) WITH ORDINALITY
                    AS u(id, message_type, destination, payload, content_type, headers, correlation_id, causation_id, deliver_at, delay,
                        ordering_key, ord)
            ), counts AS (
                SELECT ordering_key, count(*) AS n FROM input WHERE ordering_key IS NOT NULL GROUP BY ordering_key
            ), locked AS (
                INSERT INTO {keys} AS k (ordering_key, last_seq, updated_at)
                SELECT ordering_key, n, now() FROM counts ORDER BY ordering_key
                ON CONFLICT (ordering_key) DO UPDATE SET last_seq = k.last_seq + EXCLUDED.last_seq, updated_at = now()
                RETURNING k.ordering_key, k.last_seq
            )
            INSERT INTO {table} (id, message_type, destination, payload, content_type, headers, correlation_id, causation_id,
                status, attempt_count, scheduled_at, available_at, ordering_key, ordering_seq)
            SELECT i.id, i.message_type, i.destination, i.payload, i.content_type, i.headers, i.correlation_id, i.causation_id, 0, 0,
                COALESCE(i.deliver_at, now() + COALESCE(i.delay, interval '0')), COALESCE(i.deliver_at, now() + COALESCE(i.delay, interval '0')),
                i.ordering_key, l.last_seq - c.n + row_number() OVER (PARTITION BY i.ordering_key ORDER BY i.ord)
            FROM input AS i
            LEFT JOIN counts AS c ON c.ordering_key = i.ordering_key
            LEFT JOIN locked AS l ON l.ordering_key = i.ordering_key
            ORDER BY i.ord
            """;

        // One autocommitted statement. The locking CTE is MATERIALIZED so it is evaluated exactly once: a LIMIT ... FOR UPDATE
        // SKIP LOCKED subquery that the planner re-scans (for example under IN (...)) can return more than LIMIT rows.
        // RETURNING order is unspecified, so the final SELECT orders by the pre-claim available_at.
        // CR-18 payload budget: a row is claimed only if the payloads before it in the batch total less than $5, so the first row
        // is always claimed. Rows locked by "next" but cut by the budget are not updated; their locks end with the statement.
        // octet_length on bytea reads the stored length without detoasting. Measured: about +0.3 ms per claim of 100 rows.
        // ADR 0007 head check: a keyed row is claimable only if no row of its key with a lower sequence is Pending or Processing
        // (an anti-join on the ordering index). Only a key's first such row qualifies, so a batch never holds two rows of a key.
        ClaimSql =
            $"""
            WITH next AS MATERIALIZED (
                SELECT c.id, c.available_at, octet_length(c.payload) AS size
                FROM {table} AS c
                WHERE c.status IN (0, 1) AND c.available_at <= now()
                    AND (c.ordering_key IS NULL OR NOT EXISTS (
                        SELECT 1 FROM {table} AS e
                        WHERE e.ordering_key = c.ordering_key AND e.ordering_seq < c.ordering_seq AND e.status IN (0, 1)))
                ORDER BY c.available_at
                LIMIT $1
                FOR UPDATE OF c SKIP LOCKED
            ), picked AS MATERIALIZED (
                SELECT id, available_at
                FROM (
                    SELECT id, available_at, sum(size) OVER (ORDER BY available_at, id ROWS UNBOUNDED PRECEDING) - size AS before
                    FROM next
                ) AS budgeted
                WHERE before < $5
            ), claimed AS (
                UPDATE {table} AS m
                SET status = 1, lock_token = $2, locked_by = $3, attempt_count = m.attempt_count + 1,
                    last_attempt_at = now(), available_at = now() + $4
                FROM picked
                WHERE m.id = picked.id
                RETURNING {claimedColumns}, picked.available_at AS claim_order
            )
            SELECT {columns} FROM claimed ORDER BY claim_order, id
            """;

        MarkDeliveredSql =
            $"UPDATE {table} SET status = 2, delivered_at = now(), lock_token = NULL WHERE id = $1 AND lock_token = $2";

        ScheduleRetrySql =
            $"UPDATE {table} SET status = 0, available_at = now() + $3, last_error = $4, lock_token = NULL WHERE id = $1 AND lock_token = $2";

        MarkDeadLetteredSql =
            $"UPDATE {table} SET status = 3, dead_lettered_at = now(), last_error = $3, lock_token = NULL WHERE id = $1 AND lock_token = $2";

        ReleaseSql =
            $"UPDATE {table} SET status = 0, available_at = now(), attempt_count = GREATEST(attempt_count - 1, 0), " +
            "lock_token = NULL, locked_by = NULL WHERE id = $1 AND lock_token = $2";

        // ADR 0003 batch variants: each row is joined on (id, lock_token), so it is still guarded by its own token, and only rows
        // that actually changed are returned.
        MarkDeliveredBatchSql =
            $"""
            UPDATE {table} AS m SET status = 2, delivered_at = now(), lock_token = NULL
            FROM unnest($1::uuid[], $2::uuid[]) AS a(id, token)
            WHERE m.id = a.id AND m.lock_token = a.token
            RETURNING m.id, a.token
            """;

        ReleaseBatchSql =
            $"""
            UPDATE {table} AS m SET status = 0, available_at = now(), attempt_count = GREATEST(m.attempt_count - 1, 0),
                lock_token = NULL, locked_by = NULL
            FROM unnest($1::uuid[], $2::uuid[]) AS a(id, token)
            WHERE m.id = a.id AND m.lock_token = a.token
            RETURNING m.id, a.token
            """;

        DeleteDeliveredSql =
            $"""
            WITH picked AS MATERIALIZED (
                SELECT id FROM {table}
                WHERE status = 2 AND delivered_at < now() - $1
                ORDER BY delivered_at
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {table} AS m
            USING picked
            WHERE m.id = picked.id
            """;

        // ADR 0007 key cleanup, step 1 of 2 in one READ COMMITTED transaction: lock up to $2 idle keys with no Pending or
        // Processing message, oldest first. SKIP LOCKED passes over keys an enqueuing transaction holds. The NOT EXISTS here reads
        // this statement's snapshot, so it can miss a message committed after the snapshot but before the key row was locked
        // (review KO-01). Step 2 therefore checks again.
        SelectIdleKeysSql =
            $"""
            SELECT k.ordering_key FROM {keys} AS k
            WHERE k.updated_at < now() - $1
                AND NOT EXISTS (SELECT 1 FROM {table} AS m WHERE m.ordering_key = k.ordering_key AND m.status IN (0, 1))
            ORDER BY k.updated_at
            LIMIT $2
            FOR UPDATE OF k SKIP LOCKED
            """;

        // Step 2: a new statement takes a new snapshot, which sees every message committed before step 1 locked the keys. A later
        // keyed enqueue has to update the key row first, so it waits for this transaction. Only keys that are still idle are deleted.
        DeleteLockedIdleKeysSql =
            $"""
            DELETE FROM {keys} AS d
            WHERE d.ordering_key = ANY($1)
                AND NOT EXISTS (SELECT 1 FROM {table} AS m WHERE m.ordering_key = d.ordering_key AND m.status IN (0, 1))
            """;

        GetSql = $"SELECT {columns} FROM {table} WHERE id = $1";

        // Admin paging (CR-21) sorts only the narrow keys, then fetches the page's full rows by primary key, as the SQL Server
        // provider does. Sorting whole rows spilled about 400 MB to disk for Skip = 10,000 on a 1M-row table (1.6 s); the key
        // sort stays an in-memory top-N heap (about 2 MB, 0.5 s). There is deliberately no created_at index: it measured 25-28%
        // more insert cost, which every enqueue would pay for the benefit of an admin screen.
        QueryKeysPrefix = $"SELECT id, created_at FROM {table}";
        _queryPageHead = $"SELECT {claimedColumns} FROM (";
        _queryPageTail = $") AS k JOIN {table} AS m ON m.id = k.id ORDER BY k.created_at, k.id";

        // One scalar subquery per status. Each predicate matches a partial index (claim: status IN (0,1); cleanup: status = 2;
        // dead: status = 3), so the planner never needs a full heap scan. Previously a single count(*) FILTER over the
        // whole table was a parallel seq scan (about 2 s on 2M rows; review finding CR-03).
        StatisticsSql =
            $"""
            SELECT
                (SELECT count(*) FROM {table} WHERE status IN (0, 1) AND status = 0),
                (SELECT count(*) FROM {table} WHERE status IN (0, 1) AND status = 1),
                (SELECT count(*) FROM {table} WHERE status = 2),
                (SELECT count(*) FROM {table} WHERE status = 3),
                (SELECT EXTRACT(EPOCH FROM now() - min(available_at))::double precision
                 FROM {table} WHERE status IN (0, 1) AND available_at <= now())
            """;

        // ADR 0008: due messages per destination, oldest first. Reads the due part of the claim index (status IN (0, 1)).
        DestinationBacklogSql =
            $"""
            SELECT destination, count(*), EXTRACT(EPOCH FROM now() - min(available_at))::double precision
            FROM {table} WHERE status IN (0, 1) AND available_at <= now()
            GROUP BY destination ORDER BY min(available_at) LIMIT $1
            """;

        RequeueSql =
            $"UPDATE {table} SET status = 0, available_at = now(), attempt_count = 0, dead_lettered_at = NULL, lock_token = NULL " +
            "WHERE id = $1 AND status = 3";

        RequeueDeadLetteredSql = RequeueManySql(table, filterByType: false);
        RequeueDeadLetteredByTypeSql = RequeueManySql(table, filterByType: true);

        HealthSql = $"SELECT 1 FROM {table} LIMIT 1";
    }

    public string Schema { get; }

    public string TableName { get; }

    /// <summary>The quoted, schema-qualified table name.</summary>
    public string Table { get; }

    public int CommandTimeoutSeconds { get; }

    public string ClaimIndexName { get; }

    public string CleanupIndexName { get; }

    public string DeadIndexName { get; }

    public string StatusConstraintName { get; }

    public string OrderingIndexName { get; }

    public string KeysTableName { get; }

    public string KeysIdleIndexName { get; }

    public string CreateScript { get; }

    public string InsertSql { get; }

    public string InsertManySql { get; }

    public string InsertKeyedSql { get; }

    public string SelectIdleKeysSql { get; }

    public string DeleteLockedIdleKeysSql { get; }

    public string DestinationBacklogSql { get; }

    public string ClaimSql { get; }

    public string MarkDeliveredSql { get; }

    public string ScheduleRetrySql { get; }

    public string MarkDeadLetteredSql { get; }

    public string ReleaseSql { get; }

    public string MarkDeliveredBatchSql { get; }

    public string ReleaseBatchSql { get; }

    public string DeleteDeliveredSql { get; }

    public string GetSql { get; }

    /// <summary>The start of the admin key query; filters, <c>ORDER BY created_at, id</c>, <c>OFFSET</c> and <c>LIMIT</c> follow.</summary>
    public string QueryKeysPrefix { get; }

    public string StatisticsSql { get; }

    /// <summary>Wraps a complete admin key query (see <see cref="QueryKeysPrefix"/>) so that it returns the page's full rows.</summary>
    public string QueryPage(string keysSql) => _queryPageHead + keysSql + _queryPageTail;

    public string RequeueSql { get; }

    public string RequeueDeadLetteredSql { get; }

    public string RequeueDeadLetteredByTypeSql { get; }

    public string HealthSql { get; }

    /// <summary>Applies <paramref name="configure"/> to fresh options and validates them eagerly (at registration).</summary>
    public static PostgreSqlSettings Create(Action<PostgreSqlOutboxOptions>? configure)
    {
        var options = new PostgreSqlOutboxOptions();
        configure?.Invoke(options);

        var schema = SqlIdentifier.Validate(options.Schema, nameof(PostgreSqlOutboxOptions.Schema));
        var table = SqlIdentifier.Validate(options.TableName, nameof(PostgreSqlOutboxOptions.TableName));
        if (string.Equals(table, ReservedTableName, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                $"'{nameof(PostgreSqlOutboxOptions.TableName)}' cannot be '{ReservedTableName}'; DbRelay uses that table to record the schema version.",
                nameof(configure));
        }

        if (options.CommandTimeout <= TimeSpan.Zero || options.CommandTimeout.TotalSeconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(
                nameof(configure),
                options.CommandTimeout,
                $"'{nameof(PostgreSqlOutboxOptions.CommandTimeout)}' must be positive and at most int.MaxValue seconds.");
        }

        return new PostgreSqlSettings(schema, table, options.CommandTimeout);
    }

    private static string Quote(string identifier) => "\"" + identifier + "\"";

    private static string RequeueManySql(string table, bool filterByType) =>
        $"""
        WITH picked AS MATERIALIZED (
            SELECT id FROM {table}
            WHERE status = 3{(filterByType ? " AND message_type = $2" : string.Empty)}
            ORDER BY dead_lettered_at
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE {table} AS m
        SET status = 0, available_at = now(), attempt_count = 0, dead_lettered_at = NULL, lock_token = NULL
        FROM picked
        WHERE m.id = picked.id
        """;

    private static string IndexName(string table, string purpose) => BoundedName("ix_", table, "_" + purpose);

    /// <summary>
    /// Builds <c>prefix + table + suffix</c>. PostgreSQL truncates identifiers longer than 63 bytes, which could make the names of
    /// two indexes collide (and <c>IF NOT EXISTS</c> would then silently skip one), so long names are shortened deterministically
    /// with a hash of the full table name.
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
        using var stream = typeof(PostgreSqlSettings).Assembly.GetManifestResourceStream(ScriptResourceName)
            ?? throw new InvalidOperationException($"The embedded resource '{ScriptResourceName}' is missing from {typeof(PostgreSqlSettings).Assembly.GetName().Name}.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
