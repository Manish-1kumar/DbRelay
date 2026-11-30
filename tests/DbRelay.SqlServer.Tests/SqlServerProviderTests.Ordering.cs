using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Text;
using Dapper;
using DbRelay.SqlServer.Internal;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.SqlServer.Tests;

/// <summary>
/// Per-key ordering (ADR 0007), SQL Server specifics that the conformance suite does not cover: what the claim and the key cleanup
/// lock, how first use of a key behaves under concurrency, multi-statement keyed inserts, and that the head check waits for an
/// earlier row that is being changed instead of skipping it.
/// </summary>
public sealed partial class SqlServerProviderTests
{
    private static EnqueueOptions Key(string key) => new() { OrderingKey = key };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Claim_walks_past_a_large_key_backlog_without_locking_it(bool rcsi)
    {
        // Measured before this design: an UPDLOCK scan followed by the head check held a U lock on every row it rejected (6,010
        // for a claim of 10 past 6,000 waiting rows) and escalated to an X lock on the whole table.
        RequireDatabase(rcsi);
        var (_, schema) = await CreateAsync(rcsi);
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");
        await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
        await connection.OpenAsync(Ct);

        // One key whose first message is leased while 6,000 more wait (more than the 5,000 locks that trigger escalation); they
        // are the oldest due rows, so the claim walks past all of them. Then 20 messages without a key.
        await connection.ExecuteAsync(
            $"""
            INSERT INTO {sql.QualifiedTable} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            VALUES (NEWID(), N'backlog', 0x7B7D, N'application/json', 1, 1, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(hour, 1, SYSUTCDATETIME()), N'stuck', 1);
            WITH n AS (SELECT TOP (6000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {sql.QualifiedTable} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            SELECT NEWID(), N'backlog', 0x7B7D, N'application/json', 0, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(millisecond, CAST(i AS int), DATEADD(hour, -1, SYSUTCDATETIME())), N'stuck', i + 1
            FROM n;
            WITH n AS (SELECT TOP (20) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a)
            INSERT INTO {sql.QualifiedTable} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at])
            SELECT NEWID(), N'unkeyed', 0x7B7D, N'application/json', 0, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(millisecond, CAST(i AS int), DATEADD(minute, -1, SYSUTCDATETIME()))
            FROM n;
            """,
            commandTimeout: 120);

        var attemptsBefore = await LockPromotionAttemptsAsync(connection, null, sql.QualifiedTable);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        var claimed = new List<string>();
        await using (var command = new SqlCommand(sql.Claim, connection, transaction) { CommandTimeout = 120 })
        {
            AddClaimParameters(command, batchSize: 10);
            await using var reader = await command.ExecuteReaderAsync(Ct);
            while (await reader.ReadAsync(Ct))
            {
                claimed.Add(reader.GetString(1)); // message_type
            }
        }

        // The claim's locks are still held by the open transaction: they cover the 10 claimed rows only.
        var locks = await HeldLocksAsync(connection, transaction, sql.QualifiedTable);
        TestContext.Current.TestOutputHelper?.WriteLine(string.Join(Environment.NewLine, locks.Select(l => $"{l.Type} {l.Mode} {l.Count}")));
        await transaction.RollbackAsync(Ct);

        Assert.Equal(Enumerable.Repeat("unkeyed", 10), claimed);
        var keyLocks = locks.Where(l => l.Type == "KEY").Sum(l => l.Count);
        Assert.True(keyLocks <= 10 * 4, $"{keyLocks} key locks for a claim of 10"); // per row: clustered key, old and new claim-index key, id
        Assert.All(locks.Where(l => l.Type == "OBJECT"), l => Assert.Contains(l.Mode, new[] { "IS", "IU", "IX" }));
        Assert.Equal(attemptsBefore, await LockPromotionAttemptsAsync(connection, null, sql.QualifiedTable));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Idle_key_cleanup_walks_past_many_kept_keys_without_locking_them(bool rcsi)
    {
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");
        await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
        await connection.OpenAsync(Ct);

        // 6,000 idle keys that still have a Pending message (kept), older than 10 idle keys without messages (deleted).
        await connection.ExecuteAsync(
            $"""
            WITH n AS (SELECT TOP (6000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {sql.KeysTable} ([ordering_key], [last_seq], [updated_at])
            SELECT N'kept-' + CAST(i AS nvarchar(10)), 1, DATEADD(second, CAST(i AS int), DATEADD(day, -3, SYSUTCDATETIME())) FROM n;
            WITH n AS (SELECT TOP (6000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a CROSS JOIN sys.all_objects b)
            INSERT INTO {sql.QualifiedTable} ([id], [message_type], [payload], [content_type], [status], [attempt_count], [created_at], [scheduled_at], [available_at], [ordering_key], [ordering_seq])
            SELECT NEWID(), N'scheduled', 0x7B7D, N'application/json', 0, 0, SYSUTCDATETIME(), SYSUTCDATETIME(), DATEADD(day, 30, SYSUTCDATETIME()), N'kept-' + CAST(i AS nvarchar(10)), 1
            FROM n;
            WITH n AS (SELECT TOP (10) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects a)
            INSERT INTO {sql.KeysTable} ([ordering_key], [last_seq], [updated_at])
            SELECT N'idle-' + CAST(i AS nvarchar(10)), 3, DATEADD(day, -2, SYSUTCDATETIME()) FROM n;
            """,
            commandTimeout: 120);

        var attemptsBefore = await LockPromotionAttemptsAsync(connection, null, sql.KeysTable);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
        int deleted;
        await using (var command = new SqlCommand(sql.DeleteIdleKeys, connection, transaction) { CommandTimeout = 120 })
        {
            command.Parameters.Add(new SqlParameter("@max_count", System.Data.SqlDbType.Int) { Value = 1000 });
            command.Parameters.Add(new SqlParameter("@older_than_ms", System.Data.SqlDbType.BigInt) { Value = -3_600_000L });
            deleted = Convert.ToInt32(await command.ExecuteScalarAsync(Ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        var locks = await HeldLocksAsync(connection, transaction, sql.KeysTable);
        TestContext.Current.TestOutputHelper?.WriteLine(string.Join(Environment.NewLine, locks.Select(l => $"{l.Type} {l.Mode} {l.Count}")));
        await transaction.RollbackAsync(Ct);

        Assert.Equal(10, deleted);
        Assert.True(locks.Where(l => l.Type == "KEY").Sum(l => l.Count) <= 10 * 2, "only the deleted key rows are locked (primary key and idle index)");
        Assert.All(locks.Where(l => l.Type == "OBJECT"), l => Assert.Contains(l.Mode, new[] { "IS", "IU", "IX" }));
        Assert.Equal(attemptsBefore, await LockPromotionAttemptsAsync(connection, null, sql.KeysTable));

        // Through the store: the same 10 go, the 6,000 with a Pending message stay.
        var ordered = (IOrderedOutboxStore)services.GetRequiredService<IOutboxStore>();
        Assert.Equal(10, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.FromHours(1), 5000, Ct));
        Assert.Equal(6000, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.KeysTable};"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_new_key_does_not_wait_for_an_open_transaction_that_added_a_neighbouring_new_key(bool rcsi)
    {
        // A MERGE or UPDATE under HOLDLOCK would take a key-range lock for the missing key and make every other new key in the same
        // gap wait for this transaction (measured: "order-125" timed out behind an open transaction that added "order-124").
        RequireDatabase(rcsi);
        var (services, _) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();

        await using var holder = new SqlConnection(fixture.GetConnectionString(rcsi));
        await holder.OpenAsync(Ct);
        await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync(Ct);
        var held = await outbox.EnqueueAsync(holder, transaction, new TestMessage("held"), Key("order-1001"), Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        var watch = Stopwatch.StartNew();
        var after = await outbox.EnqueueStandaloneAsync(new TestMessage("after"), Key("order-1002"), timeout.Token);
        var before = await outbox.EnqueueStandaloneAsync(new TestMessage("before"), Key("order-1000"), timeout.Token);
        var unkeyed = await outbox.EnqueueStandaloneAsync(new TestMessage("unkeyed"), cancellationToken: timeout.Token);
        watch.Stop();
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(5), $"Enqueues of other new keys took {watch.Elapsed} while a transaction held a new key.");

        await transaction.CommitAsync(Ct);
        foreach (var id in new[] { held, after, before })
        {
            Assert.Equal(1L, (await admin.GetAsync(id, Ct))!.OrderingSequence);
        }

        Assert.Null((await admin.GetAsync(unkeyed, Ct))!.OrderingSequence);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Concurrent_first_use_of_a_key_never_fails_and_numbers_every_message_once(bool rcsi)
    {
        RequireDatabase(rcsi);
        var schema = NewSchema();
        var connectionString = fixture.GetConnectionString(rcsi)!;
        var ignoredDuplicates = 0;
        var services = Build(connectionString, schema, relay => relay.UseSqlServer(
            _ =>
            {
                var connection = new SqlConnection(connectionString);
                connection.InfoMessage += (_, e) =>
                {
                    if (e.Errors.Cast<SqlError>().Any(error => error.Number == 3604))
                    {
                        Interlocked.Increment(ref ignoredDuplicates);
                    }
                };
                return connection;
            },
            o => o.Schema = schema));
        await services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();

        const int Writers = 16;
        for (var round = 0; round < 5; round++)
        {
            var key = $"race-{round}";
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var writers = Enumerable.Range(0, Writers)
                .Select(i => Task.Run(
                    async () =>
                    {
                        await gate.Task;
                        return await outbox.EnqueueStandaloneAsync(new TestMessage($"{key}/{i}"), Key(key), Ct);
                    },
                    Ct))
                .ToList();
            gate.SetResult();
            var ids = await Task.WhenAll(writers); // no duplicate key error

            var sequences = new List<long>();
            foreach (var id in ids)
            {
                sequences.Add((await admin.GetAsync(id, Ct))!.OrderingSequence!.Value);
            }

            Assert.Equal(Enumerable.Range(1, Writers).Select(i => (long)i), sequences.Order());
        }

        // Informational: how often two writers raced to insert a new key's row and IGNORE_DUP_KEY discarded the loser's insert.
        TestContext.Current.TestOutputHelper?.WriteLine($"duplicate key inserts ignored (message 3604): {Volatile.Read(ref ignoredDuplicates)}");
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task Keyed_insert_of_several_statements_numbers_each_key_in_list_order(bool rcsi, bool callerTransaction)
    {
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var store = services.GetRequiredService<IOutboxStore>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        // 450 records (three keyed statements of at most 190 rows, after one statement that locks the keys), cycling over three
        // keys in non-ordinal list order, with every fourth record unkeyed.
        string?[] cycle = ["b", "a", "c", null];
        var records = Enumerable.Range(0, 450).Select(i => Record(Guid.NewGuid(), $"r{i}", cycle[i % cycle.Length])).ToList();

        await using (var connection = new SqlConnection(fixture.GetConnectionString(rcsi)))
        {
            await connection.OpenAsync(Ct);
            if (callerTransaction)
            {
                await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
                await store.InsertAsync(connection, transaction, records, Ct);
                Assert.Same(connection, transaction.Connection); // still active: not committed by DbRelay
                await transaction.CommitAsync(Ct);
            }
            else
            {
                await store.InsertAsync(connection, null, records, Ct);
            }
        }

        await using var check = new SqlConnection(fixture.GetConnectionString(rcsi));
        await check.OpenAsync(Ct);
        var stored = (await check.QueryAsync<(Guid Id, string? Key, long? Seq)>(
            $"SELECT [id], [ordering_key], [ordering_seq] FROM {sql.QualifiedTable};")).ToDictionary(r => r.Id);
        Assert.Equal(records.Count, stored.Count);
        foreach (var key in new[] { "a", "b", "c" })
        {
            var inListOrder = records.Where(r => r.OrderingKey == key).Select(r => stored[r.Id]).ToList();
            Assert.All(inListOrder, r => Assert.Equal(key, r.Key));
            Assert.Equal(Enumerable.Range(1, inListOrder.Count).Select(i => (long?)i), inListOrder.Select(r => r.Seq));
        }

        Assert.All(records.Where(r => r.OrderingKey is null), r => Assert.Equal((null, null), (stored[r.Id].Key, stored[r.Id].Seq)));
        var lastSeq = (await check.QueryAsync<(string Key, long LastSeq)>($"SELECT [ordering_key], [last_seq] FROM {sql.KeysTable} ORDER BY [ordering_key];")).ToList();
        Assert.Equal([("a", 113L), ("b", 113L), ("c", 112L)], lastSeq);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(300)]
    public async Task Keyed_insert_without_caller_transaction_is_all_or_nothing(int count)
    {
        RequireDatabase(rcsi: false);
        var (services, schema) = await CreateAsync(rcsi: false);
        var store = services.GetRequiredService<IOutboxStore>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        var records = Enumerable.Range(0, count).Select(i => Record(Guid.NewGuid(), $"r{i}", "atomic")).ToList();
        records[^1] = Record(records[0].Id, "duplicate in the last statement", "atomic");

        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);
        await Assert.ThrowsAnyAsync<DbException>(() => store.InsertAsync(connection, null, records, Ct));
        Assert.Equal(System.Data.ConnectionState.Open, connection.State);
        Assert.Equal(0, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.QualifiedTable};"));
        Assert.Equal(0, await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.KeysTable};")); // the key row was rolled back too

        // The key works normally afterwards and starts at 1.
        var id = await services.GetRequiredService<IOutbox>().EnqueueStandaloneAsync(new TestMessage("after"), Key("atomic"), Ct);
        Assert.Equal(1L, (await services.GetRequiredService<IOutboxAdmin>().GetAsync(id, Ct))!.OrderingSequence);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task One_insert_with_several_keys_locks_them_in_ordinal_order(bool rcsi)
    {
        RequireDatabase(rcsi);
        var (services, _) = await CreateAsync(rcsi);
        var store = services.GetRequiredService<IOutboxStore>();
        var outbox = services.GetRequiredService<IOutbox>();
        var connectionString = fixture.GetConnectionString(rcsi)!;

        // H holds key "b".
        await using var h = new SqlConnection(connectionString);
        await h.OpenAsync(Ct);
        await using var hTransaction = (SqlTransaction)await h.BeginTransactionAsync(Ct);
        await outbox.EnqueueAsync(h, hTransaction, new TestMessage("h"), Key("b"), Ct);

        // T inserts keys in list order b, a. In ordinal order it locks "a" first and then waits for "b"; in list order it would
        // wait for "b" without holding "a".
        await using var t = new SqlConnection(connectionString);
        await t.OpenAsync(Ct);
        await using var tTransaction = (SqlTransaction)await t.BeginTransactionAsync(Ct);
        var tInsert = store.InsertAsync(t, tTransaction, [Record(Guid.NewGuid(), "t-b", "b"), Record(Guid.NewGuid(), "t-a", "a")], Ct);
        await Task.Delay(TimeSpan.FromMilliseconds(500), Ct);
        Assert.False(tInsert.IsCompleted);

        // So a third writer of "a" waits for T.
        var third = outbox.EnqueueStandaloneAsync(new TestMessage("third"), Key("a"), Ct);
        var finished = await Task.WhenAny(third, Task.Delay(TimeSpan.FromSeconds(1), Ct));
        Assert.NotSame(third, finished);

        await hTransaction.CommitAsync(Ct);
        await tInsert.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await tTransaction.CommitAsync(Ct);
        var thirdId = await third.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        Assert.Equal(2L, (await services.GetRequiredService<IOutboxAdmin>().GetAsync(thirdId, Ct))!.OrderingSequence); // after T's "a"
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Head_check_waits_for_an_earlier_message_that_is_being_acknowledged(bool rcsi, bool commit)
    {
        // A READPAST head check would skip the locked earlier row and claim a2 while a1 may still be retried; a versioned read
        // would miss a1's acknowledgement once it commits. The claim must wait and then read a1's committed state.
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        var store = services.GetRequiredService<IOutboxStore>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        var a1 = await outbox.EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"), Ct);
        var a2 = await outbox.EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"), Ct);
        var token = Guid.NewGuid();
        Assert.Equal(a1, Assert.Single(await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(5), token, "w"), Ct)).Id);

        // a1's acknowledgement, in flight.
        await using var holder = new SqlConnection(fixture.GetConnectionString(rcsi));
        await holder.OpenAsync(Ct);
        await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync(Ct);
        await using (var ack = new SqlCommand(sql.MarkDelivered, holder, transaction))
        {
            ack.Parameters.AddWithValue("@id", a1);
            ack.Parameters.AddWithValue("@lock_token", token);
            Assert.Equal(1, Convert.ToInt32(await ack.ExecuteScalarAsync(Ct), System.Globalization.CultureInfo.InvariantCulture));
        }

        var claim = store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(5), Guid.NewGuid(), "w"), Ct);
        var finished = await Task.WhenAny(claim, Task.Delay(TimeSpan.FromSeconds(1), Ct));
        Assert.NotSame(claim, finished); // waiting for a1's committed state

        if (commit)
        {
            await transaction.CommitAsync(Ct);
            Assert.Equal(a2, Assert.Single(await claim.WaitAsync(TimeSpan.FromSeconds(30), Ct)).Id);
        }
        else
        {
            await transaction.RollbackAsync(Ct);
            Assert.Empty(await claim.WaitAsync(TimeSpan.FromSeconds(30), Ct)); // a1 is still Processing, so a2 waits
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Phase_2_never_claims_a_later_message_of_a_key_even_when_phase_1_picked_it(bool rcsi)
    {
        // Phase 2 alone decides what is claimed. Phase 1 skips the head check while no keyed row is Pending or Processing, so a keyed
        // row committed just after that check can be picked; here phase 1 is replaced by a pick of chosen rows.
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");
        var a1 = await outbox.EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"), Ct);
        var a2 = await outbox.EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"), Ct);
        var b1 = await outbox.EnqueueStandaloneAsync(new TestMessage("b1"), Key("B"), Ct);

        async Task<List<Guid>> ClaimPickedAsync(params Guid[] picked)
        {
            var batch =
                SqlServerOutboxSql.ClaimPrologue +
                $"INSERT INTO @_claimed ([sequence]) SELECT [sequence] FROM {sql.QualifiedTable} WHERE [id] IN ({string.Join(", ", picked.Select((_, i) => $"@p{i}"))});\n" +
                sql.ClaimPhase2 +
                "COMMIT TRANSACTION;";
            await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
            await connection.OpenAsync(Ct);
            await using var command = new SqlCommand(batch, connection);
            AddClaimParameters(command, batchSize: 10);
            for (var i = 0; i < picked.Length; i++)
            {
                command.Parameters.AddWithValue($"@p{i}", picked[i]);
            }

            var claimed = new List<Guid>();
            await using var reader = await command.ExecuteReaderAsync(Ct);
            while (await reader.ReadAsync(Ct))
            {
                claimed.Add(reader.GetGuid(0));
            }

            return claimed;
        }

        // a1 and a2 picked together (both Pending): only a1, the first of key A, is claimed.
        Assert.Equal(new[] { a1, b1 }.Order(), (await ClaimPickedAsync(a1, a2, b1)).Order());
        var waiting = (await admin.GetAsync(a2, Ct))!;
        Assert.Equal((OutboxMessageStatus.Pending, 0), (waiting.Status, waiting.AttemptCount));

        // a2 picked alone while a1 is Processing: nothing is claimed.
        Assert.Empty(await ClaimPickedAsync(a2));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Idle_key_cleanup_skips_a_key_that_an_open_transaction_is_enqueuing_to(bool rcsi)
    {
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var outbox = services.GetRequiredService<IOutbox>();
        var ordered = (IOrderedOutboxStore)services.GetRequiredService<IOutboxStore>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
        await connection.OpenAsync(Ct);
        await connection.ExecuteAsync(
            $"INSERT INTO {sql.KeysTable} ([ordering_key], [last_seq], [updated_at]) VALUES (N'held', 5, DATEADD(day, -1, SYSUTCDATETIME())), (N'idle', 2, DATEADD(day, -1, SYSUTCDATETIME()));");

        await using var holder = new SqlConnection(fixture.GetConnectionString(rcsi));
        await holder.OpenAsync(Ct);
        await using var transaction = (SqlTransaction)await holder.BeginTransactionAsync(Ct);
        var held = await outbox.EnqueueAsync(holder, transaction, new TestMessage("held"), Key("held"), Ct);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        Assert.Equal(1, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, timeout.Token)); // "idle" only, without waiting

        await transaction.CommitAsync(Ct);
        Assert.Equal(6L, (await services.GetRequiredService<IOutboxAdmin>().GetAsync(held, Ct))!.OrderingSequence);
        Assert.Equal(0, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct)); // "held" now has a Pending message
        Assert.Equal(["held"], (await connection.QueryAsync<string>($"SELECT [ordering_key] FROM {sql.KeysTable};")).ToList());
    }

    [Fact]
    public async Task A_keyed_enqueue_at_snapshot_isolation_fails_fast_when_another_transaction_created_the_key_later()
    {
        // Review KO-02: at SNAPSHOT isolation the key row created by another transaction after this snapshot is invisible to the
        // UPDATE, and IGNORE_DUP_KEY discards the INSERT, so the upsert loop used to spin until the command timeout. It now gives up
        // after a few passes with error 51001, and the caller retries the transaction.
        RequireDatabase(rcsi: false);
        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);
        var snapshotState = await connection.ExecuteScalarAsync<int>("SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID();");
        Assert.SkipUnless(snapshotState == 1, "ALLOW_SNAPSHOT_ISOLATION is not ON in the test database.");

        var (services, schema) = await CreateAsync(rcsi: false);
        var outbox = services.GetRequiredService<IOutbox>();
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(System.Data.IsolationLevel.Snapshot, Ct);
        await connection.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {sql.QualifiedTable};", transaction: transaction); // the snapshot starts here

        await outbox.EnqueueStandaloneAsync(new TestMessage("theirs"), Key("snap"), Ct); // creates the key after the snapshot

        var stopwatch = Stopwatch.StartNew();
        var exception = await Assert.ThrowsAsync<SqlException>(() => outbox.EnqueueAsync(transaction, new TestMessage("mine"), Key("snap"), Ct));
        Assert.Equal(SqlServerOutboxSql.KeyReservationConflictError, exception.Number);
        Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(10), $"The enqueue took {stopwatch.Elapsed} to fail.");
    }

    [Fact]
    public async Task Keys_that_differ_only_by_case_are_one_key_under_a_case_insensitive_collation()
    {
        // ADR 0007 "Collation": stricter ordering, never wrong. Documents SQL Server's default behaviour.
        RequireDatabase(rcsi: false);
        var (services, _) = await CreateAsync(rcsi: false);
        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync(Ct);
            var collation = await connection.ExecuteScalarAsync<string>("SELECT CAST(DATABASEPROPERTYEX(DB_NAME(), 'Collation') AS nvarchar(128));");
            Assert.SkipUnless(collation is not null && collation.Contains("_CI", StringComparison.Ordinal), $"The test database collation is {collation}, not case-insensitive.");
        }

        var outbox = services.GetRequiredService<IOutbox>();
        var admin = services.GetRequiredService<IOutboxAdmin>();
        var store = services.GetRequiredService<IOutboxStore>();
        var upper = await outbox.EnqueueStandaloneAsync(new TestMessage("upper"), Key("Order-1"), Ct);
        var lower = await outbox.EnqueueStandaloneAsync(new TestMessage("lower"), Key("order-1"), Ct);

        Assert.Equal(("Order-1", 1L), ((await admin.GetAsync(upper, Ct))!.OrderingKey, (await admin.GetAsync(upper, Ct))!.OrderingSequence!.Value));
        Assert.Equal(("order-1", 2L), ((await admin.GetAsync(lower, Ct))!.OrderingKey, (await admin.GetAsync(lower, Ct))!.OrderingSequence!.Value));
        Assert.Equal(upper, Assert.Single(await store.ClaimAsync(new ClaimRequest(10, TimeSpan.FromMinutes(5), Guid.NewGuid(), "w"), Ct)).Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Keyed_stress_with_expiring_leases_and_stale_batch_acknowledgements_keeps_every_key_in_order(bool rcsi)
    {
        // The BA-07 stress test with ordering keys: 600 messages over 100 keys, inserted 200 at a time (so every insert has many keys
        // and spans two keyed statements). Leases are 800 ms and a third of the workers sleep past them, so batches are acknowledged
        // late, stale or twice. Invariant checked against the database: when a message with sequence s > 1 is claimed, the message
        // with sequence s - 1 of its key is already Delivered (no dead letters here), and no batch holds two messages of one key.
        RequireDatabase(rcsi);
        var (services, schema) = await CreateAsync(rcsi);
        var store = services.GetRequiredService<IOutboxStore>();
        var batchStore = (IOutboxBatchStore)store;
        var sql = new SqlServerOutboxSql(schema, "outbox_messages");

        const int MessageCount = 600;
        const int KeyCount = 100;
        var ids = new List<Guid>();
        for (var chunk = 0; chunk < MessageCount / 200; chunk++)
        {
            var records = Enumerable.Range(0, 200).Select(i => Record(Guid.NewGuid(), $"s{chunk}-{i}", $"k{(chunk * 200 + i) % KeyCount}")).ToList();
            await store.InsertStandaloneAsync(records, Ct);
            ids.AddRange(records.Select(r => r.Id));
        }

        var delivered = new ConcurrentDictionary<Guid, int>();
        var errors = new ConcurrentQueue<Exception>();
        var violations = new ConcurrentQueue<string>();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        stop.CancelAfter(TimeSpan.FromSeconds(180));
        var done = 0;
        var claims = 0;

        async Task CheckPredecessorsAsync(IReadOnlyList<OutboxMessageDetails> claimed)
        {
            if (claimed.Select(m => m.OrderingKey).Distinct(StringComparer.Ordinal).Count() != claimed.Count)
            {
                violations.Enqueue("a batch held two messages of one key");
            }

            await using var connection = new SqlConnection(fixture.GetConnectionString(rcsi));
            await connection.OpenAsync(stop.Token);
            foreach (var message in claimed.Where(m => m.OrderingSequence > 1))
            {
                var status = await connection.ExecuteScalarAsync<byte?>(
                    $"SELECT [status] FROM {sql.QualifiedTable} WHERE [ordering_key] = @key AND [ordering_seq] = @seq;",
                    new { key = message.OrderingKey, seq = message.OrderingSequence - 1 });
                if (status != 2)
                {
                    violations.Enqueue($"{message.OrderingKey} #{message.OrderingSequence} claimed while #{message.OrderingSequence - 1} has status {status}");
                }
            }
        }

        async Task WorkerAsync(int seed)
        {
            var random = new Random(seed);
            while (Volatile.Read(ref done) == 0 && !stop.IsCancellationRequested)
            {
                try
                {
                    var token = Guid.NewGuid();
                    var claimed = await store.ClaimAsync(new ClaimRequest(random.Next(5, 40), TimeSpan.FromMilliseconds(800), token, $"w{seed}"), stop.Token);
                    if (claimed.Count == 0)
                    {
                        await Task.Delay(20, stop.Token);
                        continue;
                    }

                    Interlocked.Increment(ref claims);
                    await CheckPredecessorsAsync(claimed);
                    await Task.Delay(random.Next(0, 1200), stop.Token);
                    var items = claimed.Select(m => new OutboxAcknowledgement(m.Id, token)).OrderBy(_ => random.Next()).ToList();
                    if (random.Next(4) == 0)
                    {
                        items.Insert(random.Next(items.Count + 1), new OutboxAcknowledgement(items[random.Next(items.Count)].MessageId, Guid.NewGuid()));
                    }

                    var action = random.Next(100);
                    if (action < 70)
                    {
                        foreach (var pair in await batchStore.MarkDeliveredBatchAsync(items, stop.Token))
                        {
                            delivered.AddOrUpdate(pair.MessageId, 1, (_, n) => n + 1);
                        }
                    }
                    else if (action < 85)
                    {
                        await batchStore.ReleaseBatchAsync(items, stop.Token);
                    }
                    else
                    {
                        foreach (var item in items)
                        {
                            await store.ScheduleRetryAsync(item.MessageId, token, TimeSpan.Zero, "stress retry", stop.Token);
                        }
                    }
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }

        async Task WatchAsync()
        {
            while (Volatile.Read(ref done) == 0 && !stop.IsCancellationRequested)
            {
                if (delivered.Count == MessageCount)
                {
                    Volatile.Write(ref done, 1);
                    return;
                }

                try
                {
                    await Task.Delay(150, stop.Token);
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
            }
        }

        await Task.WhenAll(Enumerable.Range(0, 8).Select(WorkerAsync).Append(WatchAsync()));

        var retries = ((SqlServerOutboxStore)store).DeadlockRetries;
        TestContext.Current.TestOutputHelper?.WriteLine($"claims: {Volatile.Read(ref claims)}, deadlock retries: {retries}");
        Assert.Empty(errors);
        Assert.Empty(violations);
        Assert.Equal(1, Volatile.Read(ref done)); // finished, not timed out
        Assert.Equal(ids.Order(), delivered.Keys.Order());
        Assert.All(delivered.Values, count => Assert.Equal(1, count));
        var stats = await store.GetStatisticsAsync(Ct);
        Assert.Equal(0, stats.Pending + stats.Processing);
    }

    private static void AddClaimParameters(SqlCommand command, int batchSize)
    {
        command.Parameters.Add(new SqlParameter("@batch_size", System.Data.SqlDbType.Int) { Value = batchSize });
        command.Parameters.Add(new SqlParameter("@lock_token", System.Data.SqlDbType.UniqueIdentifier) { Value = Guid.NewGuid() });
        command.Parameters.Add(new SqlParameter("@worker_id", System.Data.SqlDbType.NVarChar, 256) { Value = "locks" });
        command.Parameters.Add(new SqlParameter("@lease_ms", System.Data.SqlDbType.BigInt) { Value = 60000L });
        command.Parameters.Add(new SqlParameter("@max_payload_bytes", System.Data.SqlDbType.BigInt) { Value = (long)OutboxLimits.BatchPayloadBudgetBytes });
    }

    /// <summary>The key and object locks this session holds on <paramref name="table"/> and its indexes.</summary>
    private static async Task<List<(string Type, string Mode, int Count)>> HeldLocksAsync(SqlConnection connection, SqlTransaction transaction, string table) =>
        (await connection.QueryAsync<(string Type, string Mode, int Count)>(
            """
            SELECT l.resource_type, l.request_mode, COUNT(*)
            FROM sys.dm_tran_locks AS l
            WHERE l.request_session_id = @@SPID AND l.resource_database_id = DB_ID()
              AND ((l.resource_type = N'KEY' AND l.resource_associated_entity_id IN (SELECT p.hobt_id FROM sys.partitions AS p WHERE p.object_id = OBJECT_ID(@table)))
                OR (l.resource_type = N'OBJECT' AND l.resource_associated_entity_id = OBJECT_ID(@table)))
            GROUP BY l.resource_type, l.request_mode;
            """,
            new { table },
            transaction)).ToList();

    /// <summary>How often SQL Server tried to escalate row or page locks to a table lock on <paramref name="table"/>.</summary>
    private static Task<long> LockPromotionAttemptsAsync(SqlConnection connection, SqlTransaction? transaction, string table) =>
        connection.ExecuteScalarAsync<long>(
            "SELECT COALESCE(SUM(CAST(index_lock_promotion_attempt_count AS bigint)), 0) FROM sys.dm_db_index_operational_stats(DB_ID(), OBJECT_ID(@table), NULL, NULL);",
            new { table },
            transaction);

    private static OutboxRecord Record(Guid id, string text, string? orderingKey) => new()
    {
        Id = id,
        MessageType = "provider.test",
        Payload = Encoding.UTF8.GetBytes($"{{\"text\":\"{text}\"}}"),
        ContentType = "application/json",
        OrderingKey = orderingKey,
    };
}
