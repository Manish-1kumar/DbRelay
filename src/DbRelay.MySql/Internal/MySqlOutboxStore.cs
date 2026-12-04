using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Runtime.InteropServices;
using DbRelay.Storage;
using MySqlConnector;

namespace DbRelay.MySql.Internal;

/// <summary>
/// The MySQL / MariaDB <see cref="IOutboxStore"/>. Single-row transitions are autocommitted statements guarded by the lock token;
/// claims, batched acknowledgements, cleanup and bulk requeue run in short READ COMMITTED transactions on DbRelay's own
/// connections. <see cref="InsertAsync"/> runs on the caller's connection and transaction. Per-key ordering (ADR 0007): keyed
/// inserts lock and advance the key's row in the insert's transaction, and claims take only the first Pending or Processing
/// message of each key.
/// </summary>
internal sealed class MySqlOutboxStore : IOutboxStore, IOutboxBatchStore, IOrderedOutboxStore, IOutboxDestinationBacklogStore
{
    /// <summary>Upper bound for intervals (about 54 years), far beyond any configurable delay or lease.</summary>
    private static readonly TimeSpan MaxInterval = TimeSpan.FromDays(20000);

    /// <summary>Calls estimated below this size skip the packet check: every supported server allows at least 1 MiB (MY-02).</summary>
    private const long PacketCheckThreshold = 1024 * 1024;

    private static readonly TimeSpan PacketLimitCacheTime = TimeSpan.FromMinutes(5);

    private readonly MySqlConnectionSource _connections;
    private readonly MySqlOutboxSql _sql;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, (long Limit, DateTime ReadAt)> _packetLimits = new(StringComparer.Ordinal);

    public MySqlOutboxStore(MySqlConnectionSource connections, MySqlOutboxSql sql)
    {
        _connections = connections;
        _sql = sql;
    }

    /// <summary>Error 1213/1205 retries by this store (see <see cref="MySqlConnectionSource"/>).</summary>
    internal long DeadlockRetries => _connections.DeadlockRetries;

    /// <summary>
    /// Test seam: how long a claim holds its locked candidates before leasing them. Always zero in production; tests use it to check
    /// that producers can insert while a claim holds its locks (READ COMMITTED: no gap locks).
    /// </summary>
    internal TimeSpan ClaimTestPause { get; set; }

    // ---- Enqueue ---------------------------------------------------------------------------------------------------

    public void ValidateCallerResources(DbConnection connection, DbTransaction? transaction)
    {
        ArgumentNullException.ThrowIfNull(connection);
        if (connection is not MySqlConnection)
        {
            throw new ArgumentException(
                $"DbRelay is configured for MySQL and requires a MySqlConnector.MySqlConnection; got '{connection.GetType().FullName}'.",
                nameof(connection));
        }

        if (transaction is not null and not MySqlTransaction)
        {
            throw new ArgumentException(
                $"DbRelay is configured for MySQL and requires a MySqlConnector.MySqlTransaction; got '{transaction.GetType().FullName}'.",
                nameof(transaction));
        }
    }

    public async Task InsertAsync(DbConnection connection, DbTransaction? transaction, IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        ValidateCallerResources(connection, transaction);
        ValidateBatch(records);
        var mySqlConnection = (MySqlConnection)connection;
        try
        {
            // MY-07: an unqualified outbox table resolves to the connection's current database. Inserting into another database than
            // the one DbRelay's dispatcher polls would store messages nobody delivers.
            if (_sql.Schema is null)
            {
                var database = await _connections.GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
                if (!string.Equals(mySqlConnection.Database, database, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException(
                        $"The connection's current database ('{mySqlConnection.Database}') is not the database DbRelay's own connections use ('{database}'), " +
                        "and MySqlOutboxOptions.Schema is not set, so the message would be stored where the dispatcher does not look. " +
                        "Set MySqlOutboxOptions.Schema to the outbox database, or enqueue on a connection to that database.");
                }
            }

            // Exactly the caller's connection and transaction; DbRelay never opens, closes, commits, rolls back or disposes them. With
            // no transaction passed, a keyed insert runs in a transaction of DbRelay's own on that connection (ADR 0007).
            var callerTransaction = (MySqlTransaction?)transaction;
            await CheckPacketSizeAsync(mySqlConnection, callerTransaction, records, cancellationToken).ConfigureAwait(false);
            if (!HasOrderingKey(records))
            {
                await InsertCoreAsync(mySqlConnection, callerTransaction, records, cancellationToken).ConfigureAwait(false);
            }
            else if (callerTransaction is not null)
            {
                await InsertKeyedCoreAsync(mySqlConnection, callerTransaction, records, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await InsertKeyedWithoutCallerTransactionAsync(mySqlConnection, records, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (InvalidOperationException exception) when (transaction is null && IsMissingTransactionError(exception))
        {
            // As CR-11 on SQL Server: MySqlConnector rejects a command without the connection's active transaction. DbRelay cannot
            // adopt that transaction, so it explains the fix. Other InvalidOperationExceptions pass through unchanged (MY-10).
            throw new InvalidOperationException(
                "The outbox insert was rejected because no transaction was passed while the connection has a transaction in progress. " +
                "Pass that transaction to EnqueueAsync so the outbox row commits or rolls back with your business data. See the inner exception for MySqlConnector's message.",
                exception);
        }
        catch (MySqlException exception) when (transaction is null && exception.Number == MySqlConnectionSource.TransactionInProgressErrorNumber)
        {
            // ADR 0007: a keyed insert without a transaction begins its own, which the server refused because one is already in
            // progress (begun in SQL, or with autocommit off). Nothing was begun or committed; the caller's transaction is intact.
            throw new InvalidOperationException(
                "The outbox insert was rejected because no transaction was passed while the connection has a transaction in progress " +
                "(begun with SQL or with autocommit off). Pass that transaction to EnqueueAsync so the outbox row commits or rolls back with your " +
                "business data. Nothing was written, and the transaction in progress was not changed.",
                exception);
        }
        catch (MySqlException exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The outbox insert was cancelled.", exception, cancellationToken);
        }
    }

    public Task InsertStandaloneAsync(IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        ValidateBatch(records);
        if (!HasOrderingKey(records))
        {
            return _connections.ExecuteAsync(
                async (connection, ct) =>
                {
                    await CheckPacketSizeAsync(connection, null, records, ct).ConfigureAwait(false);
                    await InsertCoreAsync(connection, null, records, ct).ConfigureAwait(false);
                    return true;
                },
                cancellationToken);
        }

        // ADR 0007: the key lock and the rows commit together, in a short READ COMMITTED transaction on DbRelay's own connection.
        // A retry after error 1213, 1205 or 1020 runs the whole transaction again: the server has rolled it back.
        return _connections.ExecuteInTransactionAsync(
            async (connection, ct) =>
            {
                await CheckPacketSizeAsync(connection, null, records, ct).ConfigureAwait(false);
                await InsertKeyedCoreAsync(connection, null, records, ct).ConfigureAwait(false);
                return true;
            },
            cancellationToken);
    }

    private static bool HasOrderingKey(IReadOnlyList<OutboxRecord> records)
    {
        foreach (var record in records)
        {
            if (record.OrderingKey is not null)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// MY-14: one call is one atomic statement, so the storage interface accepts at most <see cref="OutboxLimits.MaxEnqueueBatchSize"/>
    /// records per call (DbRelay's own enqueue API never sends more).
    /// </summary>
    private static void ValidateBatch(IReadOnlyList<OutboxRecord> records)
    {
        ArgumentNullException.ThrowIfNull(records);
        if (records.Count > OutboxLimits.MaxEnqueueBatchSize)
        {
            throw new ArgumentOutOfRangeException(nameof(records), records.Count, $"At most {OutboxLimits.MaxEnqueueBatchSize} records per insert.");
        }
    }

    /// <summary>
    /// MY-02: a statement larger than the server's <c>max_allowed_packet</c> makes the server close the connection, which on the
    /// caller's connection would end their transaction. A call that could come close is checked against the server's limit first,
    /// and rejected with an explanation instead, leaving the connection and transaction intact. The size counts the bytes as sent:
    /// escaped binary and UTF-8 text (see <see cref="EscapedLength(ReadOnlySpan{byte})"/>).
    /// </summary>
    private async Task CheckPacketSizeAsync(MySqlConnection connection, MySqlTransaction? transaction, IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        // A cheap upper bound first (every byte escaped, every character four UTF-8 bytes); most calls stop here.
        long bound = 0;
        foreach (var record in records)
        {
            bound += StatementBytesPerRow + (2L * record.Payload.Length) + (8L * TextLength(record));
        }

        if (bound < PacketCheckThreshold)
        {
            return; // every supported server allows at least this much
        }

        // Then the size as sent: each payload byte, plus one for each byte MySQL escaping may double; each text's UTF-8 bytes, likewise.
        long estimate = 0;
        foreach (var record in records)
        {
            estimate += StatementBytesPerRow + EscapedLength(record.Payload.Span) + EscapedLength(record.MessageType) + EscapedLength(record.ContentType)
                + EscapedLength(record.Destination) + EscapedLength(record.HeadersJson) + EscapedLength(record.CorrelationId) + EscapedLength(record.CausationId)
                + (OrderingKeyCopies * EscapedLength(record.OrderingKey));
        }

        var limit = await GetMaxAllowedPacketAsync(connection, transaction, cancellationToken).ConfigureAwait(false);
        if (estimate > limit)
        {
            throw new InvalidOperationException(
                $"This enqueue call is too large for the server: its statement may be up to {estimate:N0} bytes, and the server's max_allowed_packet is {limit:N0} bytes. " +
                "Enqueue the messages in several calls (in the same transaction if they must commit together), or raise max_allowed_packet. Nothing was sent.");
        }
    }

    /// <summary>
    /// Statement text per row (column list share, UNHEX, COALESCE and the parameter placeholders' values), generously. It also covers
    /// a keyed row's key lookup and its share of the key upserts (ADR 0007), whose key values are counted separately.
    /// </summary>
    private const int StatementBytesPerRow = 600;

    /// <summary>A keyed row's key is sent up to three times: stored, looked up, and in its key's upsert.</summary>
    private const int OrderingKeyCopies = 3;

    private static int TextLength(OutboxRecord record) =>
        record.MessageType.Length + record.ContentType.Length + (record.Destination?.Length ?? 0) + (record.HeadersJson?.Length ?? 0)
        + (record.CorrelationId?.Length ?? 0) + (record.CausationId?.Length ?? 0) + (OrderingKeyCopies * (record.OrderingKey?.Length ?? 0));

    /// <summary>
    /// The bytes a value takes in the statement text: its length plus one for every byte that MySQL string escaping may double
    /// (NUL, newline, carriage return, Ctrl-Z, both quotes and backslash). An upper bound for what MySqlConnector sends.
    /// </summary>
    private static long EscapedLength(ReadOnlySpan<byte> value)
    {
        long length = value.Length;
        foreach (var b in value)
        {
            if (b is 0x00 or 0x0A or 0x0D or 0x1A or 0x22 or 0x27 or 0x5C)
            {
                length++;
            }
        }

        return length;
    }

    private static long EscapedLength(string? value)
    {
        if (value is null)
        {
            return 0;
        }

        long length = System.Text.Encoding.UTF8.GetByteCount(value);
        foreach (var c in value)
        {
            if (c is '\0' or '\n' or '\r' or '\x1a' or '"' or '\'' or '\\')
            {
                length++;
            }
        }

        return length;
    }

    /// <summary>The server's <c>max_allowed_packet</c>, read on the given connection and cached per server for a few minutes.</summary>
    private async Task<long> GetMaxAllowedPacketAsync(MySqlConnection connection, MySqlTransaction? transaction, CancellationToken cancellationToken)
    {
        var key = connection.DataSource ?? string.Empty;
        if (_packetLimits.TryGetValue(key, out var cached) && cached.ReadAt > DateTime.UtcNow - PacketLimitCacheTime)
        {
            return cached.Limit;
        }

        var command = _connections.CreateCommand(connection, MySqlOutboxSql.MaxAllowedPacket, transaction);
        await using (command.ConfigureAwait(false))
        {
            var limit = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
            _packetLimits[key] = (limit, DateTime.UtcNow);
            return limit;
        }
    }

    /// <summary>MySqlConnector's error for a command without the connection's active transaction (MY-10).</summary>
    private static bool IsMissingTransactionError(InvalidOperationException exception) =>
        exception.Message.Contains("transaction", StringComparison.OrdinalIgnoreCase)
        && !exception.Message.Contains("max_allowed_packet", StringComparison.Ordinal)
        && !exception.Message.Contains("current database", StringComparison.Ordinal);

    /// <summary>
    /// One multi-row INSERT per <see cref="OutboxLimits.MaxEnqueueBatchSize"/> rows, each atomic on its own, so DbRelay never begins,
    /// commits or rolls back a transaction for records without an ordering key. DbRelay limits one enqueue call to that many
    /// messages, so a call is one statement.
    /// </summary>
    private async Task InsertCoreAsync(MySqlConnection connection, MySqlTransaction? transaction, IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        for (var start = 0; start < records.Count; start += OutboxLimits.MaxEnqueueBatchSize)
        {
            var count = Math.Min(OutboxLimits.MaxEnqueueBatchSize, records.Count - start);
            var command = _connections.CreateCommand(connection, _sql.GetInsert(count), transaction);
            await using (command.ConfigureAwait(false))
            {
                for (var i = 0; i < count; i++)
                {
                    AddRecordParameters(command.Parameters, i.ToString(CultureInfo.InvariantCulture), records[start + i]);
                }

                await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// ADR 0007: the insert of a call with ordering keys (see <see cref="MySqlOutboxSql.GetKeyedInsert"/>), as one command. It must
    /// run inside a transaction, the caller's or DbRelay's own, so that the key rows stay locked until the rows commit or roll back:
    /// concurrent transactions for one key then wait for each other and get their sequence numbers in commit order.
    /// </summary>
    private async Task InsertKeyedCoreAsync(MySqlConnection connection, MySqlTransaction? transaction, IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        var plan = KeyedInsertPlan.Create(records);
        var command = _connections.CreateCommand(connection, _sql.GetKeyedInsert(plan.Keys.Count, records.Count), transaction);
        await using (command.ConfigureAwait(false))
        {
            var parameters = command.Parameters;
            for (var g = 0; g < plan.Keys.Count; g++)
            {
                var n = g.ToString(CultureInfo.InvariantCulture);
                parameters.Add(Text("@k" + n, plan.Keys[g]));
                parameters.Add(Number("@n" + n, plan.Counts[g]));
            }

            for (var i = 0; i < records.Count; i++)
            {
                var record = records[i];
                var n = i.ToString(CultureInfo.InvariantCulture);
                AddRecordParameters(parameters, n, record);
                var group = plan.Groups[i];
                parameters.Add(Text("@ok" + n, record.OrderingKey));
                parameters.Add(Text("@ks" + n, group < 0 ? null : plan.Keys[group]));
                parameters.Add(Number("@os" + n, group < 0 ? null : plan.Offsets[i]));
            }

            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// ADR 0007: a keyed insert on a caller's connection to which no transaction was passed. The key lock and the rows must still
    /// commit together, so DbRelay begins its own transaction on that connection (guarded so that it never commits a transaction
    /// already in progress, see <see cref="MySqlConnectionSource.BeginOnCallerConnectionAsync"/>), and commits it, or rolls it back
    /// after a failure. It never commits, rolls back or disposes a transaction the caller began.
    /// </summary>
    private async Task InsertKeyedWithoutCallerTransactionAsync(MySqlConnection connection, IReadOnlyList<OutboxRecord> records, CancellationToken cancellationToken)
    {
        // Outside the try: if this fails, DbRelay's transaction was not begun, and a rollback could end the caller's.
        await _connections.BeginOnCallerConnectionAsync(connection, cancellationToken).ConfigureAwait(false);
        try
        {
            await InsertKeyedCoreAsync(connection, null, records, cancellationToken).ConfigureAwait(false);
            await _connections.CommitAsync(connection).ConfigureAwait(false);
        }
        catch
        {
            await _connections.RollbackAsync(connection).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>The ten parameters of one row of <see cref="MySqlOutboxSql.GetInsert"/>, with suffix <paramref name="n"/>.</summary>
    private static void AddRecordParameters(MySqlParameterCollection parameters, string n, OutboxRecord record)
    {
        parameters.Add(Hex("@id" + n, record.Id));
        parameters.Add(Text("@mt" + n, record.MessageType));
        parameters.Add(Text("@de" + n, record.Destination));
        parameters.Add(new MySqlParameter("@pl" + n, MySqlDbType.LongBlob) { Value = ToArray(record.Payload) });
        parameters.Add(Text("@ct" + n, record.ContentType));
        parameters.Add(LongText("@hd" + n, record.HeadersJson));
        parameters.Add(Text("@co" + n, record.CorrelationId));
        parameters.Add(Text("@ca" + n, record.CausationId));
        parameters.Add(Timestamp("@da" + n, record.DeliverAt?.UtcDateTime));
        parameters.Add(Number("@dl" + n, record.Delay is { } delay ? ToMicroseconds(delay) : null));
    }

    /// <summary>
    /// The keys of one insert call and each row's place among them (ADR 0007). <see cref="Keys"/> holds one value per distinct key,
    /// sorted ordinally, which is the order the key rows are locked in, so two calls never lock the same keys in opposite orders.
    /// <see cref="Groups"/> maps each row to its key's index (-1 without a key); <see cref="Offsets"/> is the number of the key's
    /// rows after that row in the call, so its sequence is the key's new <c>last_seq</c> minus its offset: list order within the call.
    /// </summary>
    /// <remarks>
    /// Keys are compared as the key columns compare them: <c>utf8mb4_bin</c> is a PAD SPACE collation, so keys that differ only by
    /// trailing spaces are one key in the database and one group here. Otherwise two groups would share one key row and get the
    /// same sequence numbers. Each row still stores its own key; the lookup uses the group's key, exactly as upserted.
    /// </remarks>
    private sealed class KeyedInsertPlan
    {
        private KeyedInsertPlan(List<string> keys, long[] counts, int[] groups, long[] offsets)
        {
            Keys = keys;
            Counts = counts;
            Groups = groups;
            Offsets = offsets;
        }

        public List<string> Keys { get; }

        public long[] Counts { get; }

        public int[] Groups { get; }

        public long[] Offsets { get; }

        public static KeyedInsertPlan Create(IReadOnlyList<OutboxRecord> records)
        {
            var keys = new List<string>();
            var distinct = new HashSet<string>(PadSpaceOrdinalComparer.Instance);
            foreach (var record in records)
            {
                if (record.OrderingKey is { } key && distinct.Add(key))
                {
                    keys.Add(key);
                }
            }

            keys.Sort(PadSpaceOrdinalComparer.Instance);
            var index = new Dictionary<string, int>(keys.Count, PadSpaceOrdinalComparer.Instance);
            for (var g = 0; g < keys.Count; g++)
            {
                index.Add(keys[g], g);
            }

            var counts = new long[keys.Count];
            var groups = new int[records.Count];
            for (var i = 0; i < records.Count; i++)
            {
                groups[i] = records[i].OrderingKey is { } key ? index[key] : -1;
                if (groups[i] >= 0)
                {
                    counts[groups[i]]++;
                }
            }

            var offsets = new long[records.Count];
            var seen = new long[keys.Count];
            for (var i = 0; i < records.Count; i++)
            {
                if (groups[i] >= 0)
                {
                    offsets[i] = counts[groups[i]] - ++seen[groups[i]];
                }
            }

            return new KeyedInsertPlan(keys, counts, groups, offsets);
        }
    }

    /// <summary>Ordinal comparison that ignores trailing spaces, as the PAD SPACE collation <c>utf8mb4_bin</c> does.</summary>
    private sealed class PadSpaceOrdinalComparer : IEqualityComparer<string>, IComparer<string>
    {
        public static readonly PadSpaceOrdinalComparer Instance = new();

        public int Compare(string? x, string? y) => Trimmed(x).SequenceCompareTo(Trimmed(y));

        public bool Equals(string? x, string? y) => Trimmed(x).SequenceEqual(Trimmed(y));

        public int GetHashCode(string obj) => string.GetHashCode(Trimmed(obj), StringComparison.Ordinal);

        private static ReadOnlySpan<char> Trimmed(string? value) => value.AsSpan().TrimEnd(' ');
    }

    // ---- Claim and transitions -------------------------------------------------------------------------------------

    public Task<IReadOnlyList<OutboxMessageDetails>> ClaimAsync(ClaimRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.BatchSize < 1 || request.BatchSize > OutboxLimits.MaxClaimBatchSize)
        {
            throw new ArgumentOutOfRangeException(nameof(request), request.BatchSize, $"ClaimRequest.BatchSize must be between 1 and {OutboxLimits.MaxClaimBatchSize}.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(request.MaxPayloadBytes, 1L, nameof(request));
        return _connections.ExecuteInTransactionAsync<IReadOnlyList<OutboxMessageDetails>>(
            async (connection, ct) =>
            {
                // 1. Lock due candidates in claim order, skipping rows other claimers hold, and only the first Pending or
                // Processing message of each ordering key (ADR 0007).
                var chosen = new List<Guid>(request.BatchSize);
                var keyed = new List<(Guid Id, string Key, long Sequence)>();
                var candidates = _connections.CreateCommand(connection, _sql.ClaimCandidates);
                await using (candidates.ConfigureAwait(false))
                {
                    candidates.Parameters.Add(Number("@batch_size", request.BatchSize));
                    var reader = await candidates.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        // 2. ADR 0004 payload budget: take a row only while the payloads taken before it total less than the budget,
                        // so the first row is always taken. Rows read but not taken stay locked until the commit, then are free.
                        long bytes = 0;
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            if (chosen.Count > 0 && bytes >= request.MaxPayloadBytes)
                            {
                                break;
                            }

                            var id = ParseId(reader.GetString(0));
                            chosen.Add(id);
                            bytes += reader.IsDBNull(1) ? 0 : reader.GetInt64(1);
                            if (!reader.IsDBNull(2) && !reader.IsDBNull(3))
                            {
                                keyed.Add((id, reader.GetString(2), reader.GetInt64(3)));
                            }
                        }
                    }
                }

                if (chosen.Count == 0)
                {
                    return [];
                }

                if (ClaimTestPause > TimeSpan.Zero)
                {
                    await Task.Delay(ClaimTestPause, ct).ConfigureAwait(false);
                }

                // 3. Lease them and count the attempt. With keyed candidates, the lease re-checks that each is still the first of its
                // key, against rows committed up to now (see MySqlOutboxSql.GetClaimUpdate); a batch without keys skips that.
                var bucket = MySqlOutboxSql.BucketFor(chosen.Count);
                var keyedBucket = keyed.Count == 0 ? 0 : MySqlOutboxSql.BucketFor(keyed.Count);
                var lease = _connections.CreateCommand(connection, _sql.GetClaimUpdate(bucket, keyedBucket));
                await using (lease.ConfigureAwait(false))
                {
                    AddIds(lease.Parameters, chosen, bucket);
                    lease.Parameters.Add(Hex("@lock_token", request.LockToken));
                    lease.Parameters.Add(Text("@worker_id", Truncate(request.WorkerId, OutboxLimits.MaxWorkerIdLength)));
                    lease.Parameters.Add(Number("@lease_us", ToMicroseconds(request.LeaseDuration)));
                    for (var j = 0; j < keyedBucket; j++)
                    {
                        var candidate = keyed[Math.Min(j, keyed.Count - 1)]; // pad by repeating the last candidate
                        var n = j.ToString(CultureInfo.InvariantCulture);
                        lease.Parameters.Add(Hex("@c" + n, candidate.Id));
                        lease.Parameters.Add(Text("@k" + n, candidate.Key));
                        lease.Parameters.Add(Number("@s" + n, candidate.Sequence));
                    }

                    await lease.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                // 4. Read the leased rows; only rows this claim changed carry its token.
                var rows = new Dictionary<Guid, OutboxMessageDetails>(chosen.Count);
                var select = _connections.CreateCommand(connection, _sql.GetClaimedRows(bucket));
                await using (select.ConfigureAwait(false))
                {
                    AddIds(select.Parameters, chosen, bucket);
                    select.Parameters.Add(Hex("@lock_token", request.LockToken));
                    var reader = await select.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            var details = ReadDetails(reader);
                            rows[details.Id] = details;
                        }
                    }
                }

                // Return the claim order (oldest available_at first).
                var result = new List<OutboxMessageDetails>(rows.Count);
                foreach (var id in chosen)
                {
                    if (rows.TryGetValue(id, out var details))
                    {
                        result.Add(details);
                    }
                }

                return result;
            },
            cancellationToken);
    }

    public Task<bool> MarkDeliveredAsync(Guid messageId, Guid lockToken, CancellationToken cancellationToken) =>
        GuardedAsync(_sql.MarkDelivered, messageId, lockToken, static _ => { }, cancellationToken);

    public Task<bool> ScheduleRetryAsync(Guid messageId, Guid lockToken, TimeSpan delay, string error, CancellationToken cancellationToken) =>
        GuardedAsync(
            _sql.ScheduleRetry,
            messageId,
            lockToken,
            parameters =>
            {
                parameters.Add(Number("@delay_us", ToMicroseconds(delay)));
                parameters.Add(LongText("@error", Truncate(error, OutboxLimits.MaxErrorLength)));
            },
            cancellationToken);

    public Task<bool> MarkDeadLetteredAsync(Guid messageId, Guid lockToken, string error, CancellationToken cancellationToken) =>
        GuardedAsync(
            _sql.MarkDeadLettered,
            messageId,
            lockToken,
            parameters => parameters.Add(LongText("@error", Truncate(error, OutboxLimits.MaxErrorLength))),
            cancellationToken);

    public Task<bool> ReleaseAsync(Guid messageId, Guid lockToken, CancellationToken cancellationToken) =>
        GuardedAsync(_sql.Release, messageId, lockToken, static _ => { }, cancellationToken);

    /// <summary>Every post-claim transition is guarded by <c>WHERE id = ... AND lock_token = ...</c>: zero rows means the lease was lost.</summary>
    private async Task<bool> GuardedAsync(
        string sql, Guid messageId, Guid lockToken, Action<MySqlParameterCollection> addParameters, CancellationToken cancellationToken)
    {
        var rows = await ExecuteNonQueryAsync(
            sql,
            parameters =>
            {
                parameters.Add(Hex("@id", messageId));
                parameters.Add(Hex("@lock_token", lockToken));
                addParameters(parameters);
            },
            cancellationToken).ConfigureAwait(false);
        return rows == 1;
    }

    public Task<IReadOnlyCollection<OutboxAcknowledgement>> MarkDeliveredBatchAsync(IReadOnlyList<OutboxAcknowledgement> items, CancellationToken cancellationToken) =>
        GuardedBatchAsync(items, delivered: true, cancellationToken);

    public Task<IReadOnlyCollection<OutboxAcknowledgement>> ReleaseBatchAsync(IReadOnlyList<OutboxAcknowledgement> items, CancellationToken cancellationToken) =>
        GuardedBatchAsync(items, delivered: false, cancellationToken);

    /// <summary>
    /// ADR 0003 batch: neither engine has <c>UPDATE ... RETURNING</c>, so one READ COMMITTED transaction locks the rows in primary key
    /// order (BA-07), keeps the items whose token still matches, and changes exactly those rows.
    /// </summary>
    private async Task<IReadOnlyCollection<OutboxAcknowledgement>> GuardedBatchAsync(
        IReadOnlyList<OutboxAcknowledgement> items, bool delivered, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return [];
        }

        if (items.Count > OutboxLimits.MaxClaimBatchSize)
        {
            throw new ArgumentOutOfRangeException(nameof(items), items.Count, $"At most {OutboxLimits.MaxClaimBatchSize} items per batch.");
        }

        var ids = items.Select(i => i.MessageId).Distinct().OrderBy(HexOf, StringComparer.Ordinal).ToList();
        return await _connections.ExecuteInTransactionAsync<IReadOnlyCollection<OutboxAcknowledgement>>(
            async (connection, ct) =>
            {
                var bucket = MySqlOutboxSql.BucketFor(ids.Count);
                var current = new Dictionary<Guid, Guid?>(ids.Count);
                var lockCommand = _connections.CreateCommand(connection, _sql.GetLockForBatch(bucket));
                await using (lockCommand.ConfigureAwait(false))
                {
                    AddIds(lockCommand.Parameters, ids, bucket);
                    var reader = await lockCommand.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            current[ParseId(reader.GetString(0))] = reader.IsDBNull(1) ? null : ParseId(reader.GetString(1));
                        }
                    }
                }

                var matched = items.Where(i => current.TryGetValue(i.MessageId, out var token) && token == i.LockToken).ToHashSet();
                if (matched.Count == 0)
                {
                    return matched;
                }

                // A message ID appears at most once among the matches: a row has one current token.
                var pairs = matched.OrderBy(i => HexOf(i.MessageId), StringComparer.Ordinal).ToList();
                var updateBucket = MySqlOutboxSql.BucketFor(pairs.Count);
                var update = _connections.CreateCommand(connection, _sql.GetBatchUpdate(updateBucket, delivered));
                await using (update.ConfigureAwait(false))
                {
                    for (var i = 0; i < updateBucket; i++)
                    {
                        var pair = pairs[Math.Min(i, pairs.Count - 1)]; // pad by repeating the last pair
                        var n = i.ToString(CultureInfo.InvariantCulture);
                        update.Parameters.Add(Hex("@i" + n, pair.MessageId));
                        update.Parameters.Add(Hex("@t" + n, pair.LockToken));
                    }

                    // MY-06: each row is guarded by its own (id, lock_token) pair in SQL too, and every matched row must have changed. The
                    // rows are locked by the step above, so a difference means the database changed them anyway: roll back instead.
                    var changed = await update.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    if (changed != pairs.Count)
                    {
                        throw new InvalidOperationException(
                            $"A batched acknowledgement changed {changed} rows instead of the {pairs.Count} it had locked; nothing was changed.");
                    }
                }

                return matched;
            },
            cancellationToken).ConfigureAwait(false);
    }

    // ---- Maintenance and administration ------------------------------------------------------------------------------

    public async Task<int> DeleteDeliveredAsync(TimeSpan olderThan, int maxCount, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(olderThan, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);

        var total = 0;
        while (total < maxCount)
        {
            var chunk = Math.Min(maxCount - total, MySqlOutboxSql.MaxRowsPerBulkStatement);
            var deleted = await ExecuteInTransactionAsync(
                _sql.DeleteDelivered,
                parameters =>
                {
                    parameters.Add(Number("@older_than_us", ToMicroseconds(olderThan)));
                    parameters.Add(Number("@max_count", chunk));
                },
                cancellationToken).ConfigureAwait(false);

            total += deleted;
            if (deleted < chunk)
            {
                break;
            }
        }

        return total;
    }

    /// <summary>
    /// ADR 0007: deletes idle key rows in chunks, each in its own short READ COMMITTED transaction: lock up to a chunk of idle keys
    /// that have no Pending or Processing message, skipping keys an enqueuer holds (see <see cref="MySqlOutboxSql.SelectIdleKeys"/>),
    /// then delete exactly those rows. Times come from the database clock.
    /// </summary>
    public async Task<int> DeleteIdleOrderingKeysAsync(TimeSpan olderThan, int maxCount, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(olderThan, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);

        var total = 0;
        while (total < maxCount)
        {
            var chunk = Math.Min(maxCount - total, MySqlOutboxSql.MaxKeysPerDelete);
            var outcome = await UnlessRecordChangedAsync(_connections.ExecuteInTransactionAsync(
                async (connection, ct) =>
                {
                    var keys = new List<string>(chunk);
                    var select = _connections.CreateCommand(connection, _sql.SelectIdleKeys);
                    await using (select.ConfigureAwait(false))
                    {
                        select.Parameters.Add(Number("@older_than_us", ToMicroseconds(olderThan)));
                        select.Parameters.Add(Number("@max_count", chunk));
                        var reader = await select.ExecuteReaderAsync(ct).ConfigureAwait(false);
                        await using (reader.ConfigureAwait(false))
                        {
                            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                            {
                                keys.Add(reader.GetString(0));
                            }
                        }
                    }

                    if (keys.Count == 0)
                    {
                        return (0, 0);
                    }

                    var bucket = MySqlOutboxSql.BucketFor(keys.Count);
                    var delete = _connections.CreateCommand(connection, _sql.GetDeleteKeys(bucket));
                    await using (delete.ConfigureAwait(false))
                    {
                        for (var i = 0; i < bucket; i++)
                        {
                            delete.Parameters.Add(Text("@k" + i.ToString(CultureInfo.InvariantCulture), keys[Math.Min(i, keys.Count - 1)])); // pad by repeating the last key
                        }

                        return (keys.Count, await delete.ExecuteNonQueryAsync(ct).ConfigureAwait(false));
                    }
                },
                cancellationToken)).ConfigureAwait(false);

            if (outcome is not { } result)
            {
                break; // a key changed under this cleanup: it is in use, so it was not idle; the next run tries again
            }

            var (locked, deleted) = result;
            total += deleted;
            if (locked < chunk)
            {
                break;
            }
        }

        return total;
    }

    /// <summary>
    /// The key cleanup after its retries: on MariaDB 11.8 and later (<c>innodb_snapshot_isolation</c> on by default), a locking
    /// read of a key row that an enqueue changed after the statement's read view fails with error 1020. That key is in use, so it
    /// is not idle: the cleanup stops for this run instead of failing, and the maintenance service tries again on its next run.
    /// </summary>
    private static async Task<(int Locked, int Deleted)?> UnlessRecordChangedAsync(Task<(int Locked, int Deleted)> chunk)
    {
        try
        {
            return await chunk.ConfigureAwait(false);
        }
        catch (MySqlException exception) when (exception.Number == MySqlConnectionSource.RecordChangedErrorNumber)
        {
            return null;
        }
    }

    public Task<OutboxMessageDetails?> GetAsync(Guid messageId, CancellationToken cancellationToken) =>
        _connections.ExecuteAsync(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, _sql.SelectById);
                await using (command.ConfigureAwait(false))
                {
                    command.Parameters.Add(Hex("@id", messageId));
                    var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadDetails(reader) : null;
                    }
                }
            },
            cancellationToken);

    public Task<IReadOnlyList<OutboxMessageDetails>> QueryAsync(OutboxQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (query.MessageType is { Length: > OutboxLimits.MaxMessageTypeLength })
        {
            return Task.FromResult<IReadOnlyList<OutboxMessageDetails>>([]);
        }

        var text = _sql.GetQuery(
            query.Status is not null, query.MessageType is not null, query.CreatedAfter is not null, query.CreatedBefore is not null, query.Destination is not null);
        return _connections.ExecuteAsync<IReadOnlyList<OutboxMessageDetails>>(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, text);
                await using (command.ConfigureAwait(false))
                {
                    var parameters = command.Parameters;
                    if (query.Status is { } status)
                    {
                        parameters.Add(Number("@status", (int)status));
                    }

                    if (query.MessageType is { } messageType)
                    {
                        parameters.Add(Text("@message_type", messageType));
                    }

                    if (query.CreatedAfter is { } after)
                    {
                        parameters.Add(Timestamp("@created_after", after.UtcDateTime));
                    }

                    if (query.CreatedBefore is { } before)
                    {
                        parameters.Add(Timestamp("@created_before", before.UtcDateTime));
                    }

                    if (query.Destination is { } destination)
                    {
                        parameters.Add(Text("@destination", destination));
                    }

                    parameters.Add(Number("@skip", query.Skip));
                    parameters.Add(Number("@take", query.Take));

                    var results = new List<OutboxMessageDetails>(Math.Min(query.Take, 128));
                    var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            results.Add(ReadDetails(reader));
                        }
                    }

                    return results;
                }
            },
            cancellationToken);
    }

    public Task<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken) =>
        _connections.ExecuteAsync(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, _sql.Statistics);
                await using (command.ConfigureAwait(false))
                {
                    var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            throw new InvalidOperationException("The outbox statistics query returned no row.");
                        }

                        return new OutboxStatistics
                        {
                            Pending = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
                            Processing = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                            Delivered = Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                            DeadLettered = Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
                            OldestDueAge = reader.IsDBNull(4)
                                ? null
                                : TimeSpan.FromMicroseconds(Math.Max(0, Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture))),
                        };
                    }
                }
            },
            cancellationToken);

    public Task<IReadOnlyList<OutboxDestinationBacklog>> GetDestinationBacklogAsync(int maxDestinations, CancellationToken cancellationToken) =>
        _connections.ExecuteAsync<IReadOnlyList<OutboxDestinationBacklog>>(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, _sql.DestinationBacklog);
                await using (command.ConfigureAwait(false))
                {
                    command.Parameters.Add(Number("@max_destinations", maxDestinations));
                    var result = new List<OutboxDestinationBacklog>();
                    var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            result.Add(new OutboxDestinationBacklog
                            {
                                Destination = reader.IsDBNull(0) ? null : reader.GetString(0),
                                Due = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                                OldestDueAge = TimeSpan.FromMicroseconds(Math.Max(0, Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture))),
                            });
                        }
                    }

                    return result;
                }
            },
            cancellationToken);

    public async Task<bool> RequeueAsync(Guid messageId, CancellationToken cancellationToken) =>
        await ExecuteNonQueryAsync(_sql.Requeue, parameters => parameters.Add(Hex("@id", messageId)), cancellationToken).ConfigureAwait(false) == 1;

    public async Task<int> RequeueDeadLetteredAsync(string? messageType, int maxCount, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);
        if (messageType is { Length: > OutboxLimits.MaxMessageTypeLength })
        {
            return 0;
        }

        var sql = messageType is null ? _sql.RequeueDeadLettered : _sql.RequeueDeadLetteredOfType;
        var total = 0;
        while (total < maxCount)
        {
            var chunk = Math.Min(maxCount - total, MySqlOutboxSql.MaxRowsPerBulkStatement);
            var requeued = await ExecuteInTransactionAsync(
                sql,
                parameters =>
                {
                    parameters.Add(Number("@max_count", chunk));
                    if (messageType is not null)
                    {
                        parameters.Add(Text("@message_type", messageType));
                    }
                },
                cancellationToken).ConfigureAwait(false);

            total += requeued;
            if (requeued < chunk)
            {
                break;
            }
        }

        return total;
    }

    /// <summary>The table must answer and have the indexes and columns this provider uses (MY-08).</summary>
    public Task CheckHealthAsync(CancellationToken cancellationToken) =>
        _connections.ExecuteAsync(
            async (connection, ct) =>
            {
                await MySqlOutboxSchemaManager.VerifyShapeAsync(_connections, connection, _sql, ct).ConfigureAwait(false);
                return true;
            },
            cancellationToken);

    // ---- Helpers -----------------------------------------------------------------------------------------------------

    private Task<int> ExecuteNonQueryAsync(string sql, Action<MySqlParameterCollection> addParameters, CancellationToken cancellationToken) =>
        _connections.ExecuteAsync(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, sql);
                await using (command.ConfigureAwait(false))
                {
                    addParameters(command.Parameters);
                    return await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            },
            cancellationToken);

    /// <summary>One statement in its own READ COMMITTED transaction (no gap locks on the scanned range).</summary>
    private Task<int> ExecuteInTransactionAsync(string sql, Action<MySqlParameterCollection> addParameters, CancellationToken cancellationToken) =>
        _connections.ExecuteInTransactionAsync(
            async (connection, ct) =>
            {
                var command = _connections.CreateCommand(connection, sql);
                await using (command.ConfigureAwait(false))
                {
                    addParameters(command.Parameters);
                    return await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            },
            cancellationToken);

    private static void AddIds(MySqlParameterCollection parameters, List<Guid> ids, int bucket)
    {
        for (var i = 0; i < bucket; i++)
        {
            parameters.Add(Hex("@i" + i.ToString(CultureInfo.InvariantCulture), ids[Math.Min(i, ids.Count - 1)])); // pad by repeating the last ID
        }
    }

    /// <summary>
    /// Maps the current row. A row that cannot be mapped becomes an <see cref="UnreadableRow"/> placeholder instead of failing the
    /// whole result set; otherwise one bad row would wedge its claim batch in Processing forever (CR-01 / FU-01).
    /// </summary>
    private static OutboxMessageDetails ReadDetails(DbDataReader reader)
    {
        try
        {
            return ReadDetailsCore(reader);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return UnreadableRow.Create(
                ParseId(reader.GetString(0)),
                TryRead(() => (OutboxMessageStatus)Convert.ToInt32(reader.GetValue(8), CultureInfo.InvariantCulture)),
                TryRead(() => reader.GetInt32(9)),
                exception);
        }
    }

    private static T? TryRead<T>(Func<T> read)
        where T : struct
    {
        try
        {
            return read();
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static OutboxMessageDetails ReadDetailsCore(DbDataReader reader) => new()
    {
        Id = ParseId(reader.GetString(0)),
        MessageType = reader.GetString(1),
        Destination = GetNullableString(reader, 2),
        Payload = reader.IsDBNull(3) ? [] : (byte[])reader.GetValue(3),
        ContentType = reader.GetString(4),
        Headers = OutboxHeaders.Deserialize(GetNullableString(reader, 5)),
        CorrelationId = GetNullableString(reader, 6),
        CausationId = GetNullableString(reader, 7),
        Status = (OutboxMessageStatus)Convert.ToInt32(reader.GetValue(8), CultureInfo.InvariantCulture),
        AttemptCount = reader.GetInt32(9),
        CreatedAt = ToUtc(reader.GetDateTime(10)),
        ScheduledAt = ToUtc(reader.GetDateTime(11)),
        AvailableAt = ToUtc(reader.GetDateTime(12)),
        LockedBy = GetNullableString(reader, 13),
        LastAttemptAt = GetNullableUtc(reader, 14),
        DeliveredAt = GetNullableUtc(reader, 15),
        DeadLetteredAt = GetNullableUtc(reader, 16),
        LastError = GetNullableString(reader, 17),
        OrderingKey = GetNullableString(reader, 18),
        OrderingSequence = reader.IsDBNull(19) ? null : reader.GetInt64(19),
    };

    private static string? GetNullableString(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static DateTimeOffset? GetNullableUtc(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : ToUtc(reader.GetDateTime(ordinal));

    private static DateTimeOffset ToUtc(DateTime value) => new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);

    /// <summary>The 32 hex digits stored for a GUID (its "N" format), which is also its canonical sort key (BA-07).</summary>
    private static string HexOf(Guid id) => id.ToString("N", CultureInfo.InvariantCulture);

    private static Guid ParseId(string hex) => Guid.ParseExact(hex, "N");

    /// <summary>Whole microseconds, clamped to [0, <see cref="MaxInterval"/>].</summary>
    private static long ToMicroseconds(TimeSpan interval)
    {
        if (interval <= TimeSpan.Zero)
        {
            return 0;
        }

        return (interval > MaxInterval ? MaxInterval : interval).Ticks / (TimeSpan.TicksPerMillisecond / 1000);
    }

    private static string? Truncate(string? value, int maxLength) =>
        value is not null && value.Length > maxLength ? value[..maxLength] : value;

    private static byte[] ToArray(ReadOnlyMemory<byte> payload) =>
        MemoryMarshal.TryGetArray(payload, out var segment) && segment.Array is { } array && segment.Offset == 0 && segment.Count == array.Length
            ? array
            : payload.ToArray();

    private static MySqlParameter Hex(string name, Guid value) =>
        new(name, MySqlDbType.VarChar, MySqlOutboxSql.HexPerId) { Value = HexOf(value) };

    private static MySqlParameter Text(string name, string? value) =>
        new(name, MySqlDbType.VarChar) { Value = (object?)value ?? DBNull.Value };

    private static MySqlParameter LongText(string name, string? value) =>
        new(name, MySqlDbType.MediumText) { Value = (object?)value ?? DBNull.Value };

    private static MySqlParameter Number(string name, long? value) =>
        new(name, MySqlDbType.Int64) { Value = value is { } v ? v : DBNull.Value };

    private static MySqlParameter Timestamp(string name, DateTime? utc) =>
        new(name, MySqlDbType.DateTime) { Value = utc is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Unspecified) : DBNull.Value };
}
