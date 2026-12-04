using System.Collections.Concurrent;
using System.Data.Common;
using System.Text.RegularExpressions;
using Dapper;
using DbRelay.Oracle.Internal;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;
using static DbRelay.Oracle.Tests.OracleTestHelpers;

namespace DbRelay.Oracle.Tests;

/// <summary>
/// Oracle-specific per-key ordering (ADR 0007) beyond the conformance suite: the keyed insert block (several keys, several
/// <c>INSERT ALL</c> statements, concurrent first use of a key, which <c>MERGE</c> cannot do atomically), the head check against
/// locked and uncommitted rows, and the idle key cleanup next to an enqueuing transaction.
/// </summary>
public sealed class OracleOrderingTests(OracleFixture fixture)
{
    private const string AnyConnectionString = "User Id=x;Password=y;Data Source=localhost:1521/FREEPDB1";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    private static ServiceProvider Build(string connectionString, string schema)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseOracle(connectionString, o => o.Schema = schema);
            relay.DisableDispatcher();
        });
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
    }

    private async Task<(ServiceProvider Services, string Schema)> CreateAsync()
    {
        var schema = NewSchemaName();
        await CreateSchemaAsync(fixture, schema);
        var provider = Build(fixture.ConnectionString, schema);
        await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        return (provider, schema);
    }

    private static OutboxRecord Record(string? key, Guid? id = null) => new()
    {
        Id = id ?? Guid.NewGuid(),
        MessageType = "oracle.ordering",
        Payload = "{}"u8.ToArray(),
        ContentType = "application/json",
        OrderingKey = key,
    };

    private static ClaimRequest Claim(Guid? token = null) => new(100, TimeSpan.FromMinutes(5), token ?? Guid.NewGuid(), "ordering");

    private async Task<long?> LastSeqAsync(string schema, string key)
    {
        await using var connection = await fixture.OpenAsync();
        return await connection.ExecuteScalarAsync<long?>(
            $"SELECT LAST_SEQ FROM {Quote(schema)}.\"OUTBOX_MESSAGES_KEYS\" WHERE ORDERING_KEY = :Key", new { Key = key });
    }

    // ---- Without a database -----------------------------------------------------------------------------------------------

    [Fact]
    public void The_key_layout_sorts_keys_ordinally_and_numbers_each_key_in_list_order()
    {
        Assert.Null(OracleOutboxStore.KeyLayout.Create([Record(null), Record(null)]));

        var layout = OracleOutboxStore.KeyLayout.Create([Record("b"), Record("B"), Record(null), Record("b"), Record("a"), Record("B"), Record("b")]);
        Assert.NotNull(layout);
        Assert.Equal(["B", "a", "b"], layout.Keys); // ordinal: upper case before lower case
        Assert.Equal([2, 1, 3], layout.Counts);
        Assert.Equal([2, 0, -1, 2, 1, 0, 2], layout.KeyIndexes);
        Assert.Equal([1, 1, 0, 2, 1, 2, 3], layout.Positions);
    }

    [Fact]
    public void The_keyed_insert_locks_keys_in_order_before_inserting_and_numbers_rows_from_their_own_key()
    {
        var sql = new OracleOutboxSql(null, "outbox_messages");
        var block = sql.GetKeyedInsert([1, -1, 0, 1], 2);

        Assert.StartsWith("DECLARE\n", block, StringComparison.Ordinal);
        Assert.EndsWith("END;", block, StringComparison.Ordinal);
        var first = block.IndexOf("reserve(v_k0, :n0, v_b0);", StringComparison.Ordinal);
        var second = block.IndexOf("reserve(v_k1, :n1, v_b1);", StringComparison.Ordinal);
        var insert = block.IndexOf("\nINSERT ALL", StringComparison.Ordinal);
        Assert.True(first > 0 && first < second && second < insert, block);
        Assert.Contains("v_k0 NVARCHAR2(256) := :k0;", block, StringComparison.Ordinal);

        var values = Regex.Matches(block, @"VALUES \((:id\d+).*\)$", RegexOptions.Multiline).Select(m => m.Value).ToArray();
        Assert.Equal(4, values.Length);
        Assert.EndsWith(", v_k1, v_b1 + :os0)", values[0], StringComparison.Ordinal);
        Assert.EndsWith(", NULL, NULL)", values[1], StringComparison.Ordinal);
        Assert.EndsWith(", v_k0, v_b0 + :os2)", values[2], StringComparison.Ordinal);
        Assert.EndsWith(", v_k1, v_b1 + :os3)", values[3], StringComparison.Ordinal);
        Assert.DoesNotContain(":os1", block, StringComparison.Ordinal);

        // The key row is updated first and inserted only when missing; a duplicate from a concurrent first use is retried.
        Assert.Contains("UPDATE \"OUTBOX_MESSAGES_KEYS\" SET LAST_SEQ = LAST_SEQ + p_count", block, StringComparison.Ordinal);
        Assert.Contains("WHEN DUP_VAL_ON_INDEX THEN", block, StringComparison.Ordinal);
        Assert.DoesNotContain("MERGE", block, StringComparison.Ordinal);

        // The common layout (every record with one key) is cached by row count.
        Assert.Same(sql.GetKeyedInsert([0, 0, 0], 1), sql.GetKeyedInsert(new int[3], 1));
    }

    [Fact]
    public async Task An_empty_ordering_key_is_rejected_before_any_connection_opens()
    {
        // Oracle stores '' as NULL (K17), so the store refuses it instead of failing in the database.
        await using var services = Build(AnyConnectionString, "s");
        var store = services.GetRequiredService<IOutboxStore>();
        var ex = await Assert.ThrowsAsync<ArgumentException>(() => store.InsertStandaloneAsync([Record(string.Empty)], Ct));
        Assert.Equal("records", ex.ParamName);
    }

    // ---- Keyed inserts ----------------------------------------------------------------------------------------------------

    [Fact]
    public async Task One_call_with_several_keys_and_unkeyed_records_numbers_each_key_in_list_order()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            var admin = services.GetRequiredService<IOutboxAdmin>();
            OutboxRecord[] records = [Record("A"), Record("B"), Record(null), Record("A"), Record("C"), Record("B"), Record("A")];
            await using (var connection = await fixture.OpenAsync())
            await using (var transaction = await connection.BeginTransactionAsync(Ct))
            {
                await store.InsertAsync(connection, transaction, records, Ct);
                await transaction.CommitAsync(Ct);
            }

            long?[] expected = [1, 1, null, 2, 1, 2, 3];
            for (var i = 0; i < records.Length; i++)
            {
                var stored = await admin.GetAsync(records[i].Id, Ct);
                Assert.Equal(records[i].OrderingKey, stored!.OrderingKey);
                Assert.Equal(expected[i], stored.OrderingSequence);
            }

            // A second call continues each key's numbering, standalone (autocommitted) this time.
            OutboxRecord[] more = [Record("B"), Record("A")];
            await store.InsertStandaloneAsync(more, Ct);
            Assert.Equal(3L, (await admin.GetAsync(more[0].Id, Ct))!.OrderingSequence);
            Assert.Equal(4L, (await admin.GetAsync(more[1].Id, Ct))!.OrderingSequence);
            Assert.Equal(4L, await LastSeqAsync(schema, "A"));
            Assert.Equal(3L, await LastSeqAsync(schema, "B"));
            Assert.Equal(1L, await LastSeqAsync(schema, "C"));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task A_keyed_call_of_several_statements_is_numbered_in_list_order_and_all_or_nothing()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            var admin = services.GetRequiredService<IOutboxAdmin>();
            var store = services.GetRequiredService<IOutboxStore>();
            var options = new EnqueueOptions { OrderingKey = "K" };

            // 200 messages: three INSERT ALL statements (83 + 83 + 34 rows) in one block.
            IReadOnlyList<Guid> ids;
            await using (var connection = await fixture.OpenAsync())
            await using (var transaction = await connection.BeginTransactionAsync(Ct))
            {
                ids = await outbox.EnqueueManyAsync(connection, transaction, Enumerable.Range(0, 200).Select(i => new TestMessage($"m{i}")), options, Ct);
                await transaction.CommitAsync(Ct);
            }

            foreach (var i in new[] { 0, 82, 83, 165, 166, 199 })
            {
                Assert.Equal(i + 1L, (await admin.GetAsync(ids[i], Ct))!.OrderingSequence);
            }

            // The largest call, failing in its last statement: nothing is inserted and the key's numbering does not move, even in a
            // transaction the caller then commits.
            var records = Enumerable.Range(0, OutboxLimits.MaxEnqueueBatchSize).Select(_ => Record("K")).ToList();
            records[^1] = Record("K", records[0].Id);
            await using (var connection = await fixture.OpenAsync())
            await using (var transaction = await connection.BeginTransactionAsync(Ct))
            {
                await Assert.ThrowsAnyAsync<DbException>(() => store.InsertAsync(connection, transaction, records, Ct));
                await transaction.CommitAsync(Ct);
            }

            Assert.Null(await admin.GetAsync(records[1].Id, Ct));
            Assert.Equal(200L, await LastSeqAsync(schema, "K"));
            await Assert.ThrowsAnyAsync<DbException>(() => store.InsertStandaloneAsync(records, Ct));
            Assert.Equal(200L, await LastSeqAsync(schema, "K"));

            // The same call without the duplicate succeeds and continues the numbering.
            records[^1] = Record("K");
            await store.InsertStandaloneAsync(records, Ct);
            Assert.Equal(201L, (await admin.GetAsync(records[0].Id, Ct))!.OrderingSequence);
            Assert.Equal(1200L, (await admin.GetAsync(records[^1].Id, Ct))!.OrderingSequence);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task Concurrent_first_use_of_a_new_key_never_fails_and_numbers_without_gaps_or_duplicates()
    {
        // Oracle's MERGE is not an atomic upsert: two sessions inserting the same new key could hit ORA-00001. The keyed insert
        // updates first, inserts when the key is missing, and on DUP_VAL_ON_INDEX updates the row the other session committed.
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            var admin = services.GetRequiredService<IOutboxAdmin>();
            const int Sessions = 12;
            const int PerCall = 3;
            for (var round = 0; round < 5; round++)
            {
                var key = $"new-key-{round}";
                var ids = new ConcurrentBag<Guid>();
                using var ready = new CountdownEvent(Sessions);
                var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var tasks = Enumerable.Range(0, Sessions).Select(session => Task.Run(async () =>
                {
                    var records = Enumerable.Range(0, PerCall).Select(_ => Record(key)).ToList();
                    await using var connection = await fixture.OpenAsync();
                    await using var transaction = await connection.BeginTransactionAsync(Ct);
                    ready.Signal();
                    await start.Task.WaitAsync(Ct); // every session is connected: start the inserts together
                    await store.InsertAsync(connection, transaction, records, Ct);
                    await Task.Delay(session % 3 * 20, Ct); // hold the key lock for a moment, so others queue behind it
                    if (session % 4 == 3)
                    {
                        await transaction.RollbackAsync(Ct); // a rolled-back first use leaves no gap
                        return;
                    }

                    await transaction.CommitAsync(Ct);
                    foreach (var record in records)
                    {
                        ids.Add(record.Id);
                    }
                }, Ct)).ToArray();
                await Task.Run(() => ready.Wait(TimeSpan.FromSeconds(60), Ct), Ct);
                start.SetResult();
                await Task.WhenAll(tasks);

                var committed = Sessions - (Sessions / 4);
                var sequences = new List<long>();
                foreach (var id in ids)
                {
                    sequences.Add((await admin.GetAsync(id, Ct))!.OrderingSequence!.Value);
                }

                Assert.Equal(Enumerable.Range(1, committed * PerCall).Select(n => (long)n), sequences.Order());
                Assert.Equal(committed * PerCall, await LastSeqAsync(schema, key));
            }
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    // ---- Claims -----------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_head_check_sees_an_earlier_row_that_another_session_has_locked_or_changed_without_committing()
    {
        // SKIP LOCKED applies only to the rows the claim locks; the head check reads the committed rows whatever their locks.
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            OutboxRecord a1 = Record("A"), a2 = Record("A");
            await store.InsertStandaloneAsync([a1], Ct);
            await store.InsertStandaloneAsync([a2], Ct);
            var table = $"{Quote(schema)}.\"OUTBOX_MESSAGES\"";

            await using (var blocker = await fixture.OpenAsync())
            await using (var transaction = await blocker.BeginTransactionAsync(Ct))
            {
                // a1 is locked by another session: the claim skips it, and a2 must still wait behind it.
                await blocker.ExecuteAsync($"SELECT ID FROM {table} WHERE ID = :Id FOR UPDATE", new { Id = a1.Id.ToByteArray() }, transaction);
                Assert.Empty(await store.ClaimAsync(Claim(), Ct));
                await transaction.RollbackAsync(Ct);
            }

            var token = Guid.NewGuid();
            Assert.Equal(a1.Id, Assert.Single(await store.ClaimAsync(Claim(token), Ct)).Id);

            await using (var other = await fixture.OpenAsync())
            await using (var transaction = await other.BeginTransactionAsync(Ct))
            {
                // a1's acknowledgement is not committed yet, so a1 is still Processing for everyone else.
                Assert.Equal(1, await other.ExecuteAsync(
                    $"UPDATE {table} SET STATUS = 2, DELIVERED_AT = SYS_EXTRACT_UTC(SYSTIMESTAMP), LOCK_TOKEN = NULL WHERE ID = :Id AND LOCK_TOKEN = :Token",
                    new { Id = a1.Id.ToByteArray(), Token = token.ToByteArray() },
                    transaction));
                Assert.Empty(await store.ClaimAsync(Claim(), Ct));
                await transaction.CommitAsync(Ct);
            }

            Assert.Equal(a2.Id, Assert.Single(await store.ClaimAsync(Claim(), Ct)).Id);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    // ---- Idle key cleanup -------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Idle_key_cleanup_skips_a_key_that_an_enqueuing_transaction_holds()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            var ordered = (IOrderedOutboxStore)store;
            var outbox = services.GetRequiredService<IOutbox>();
            var admin = services.GetRequiredService<IOutboxAdmin>();
            var options = new EnqueueOptions { OrderingKey = "K" };

            // K's only message is delivered, so K is idle as far as committed data goes.
            await outbox.EnqueueStandaloneAsync(new TestMessage("first"), options, Ct);
            var token = Guid.NewGuid();
            Assert.True(await store.MarkDeliveredAsync(Assert.Single(await store.ClaimAsync(Claim(token), Ct)).Id, token, Ct));

            await using var connection = await fixture.OpenAsync();
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            var second = await outbox.EnqueueAsync(connection, transaction, new TestMessage("second"), options, Ct);

            // The enqueuing transaction holds K's row: the cleanup passes over it at once instead of waiting or deleting it.
            var cleanup = ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct);
            Assert.Equal(0, await cleanup.WaitAsync(TimeSpan.FromSeconds(20), Ct));
            await transaction.CommitAsync(Ct);

            Assert.Equal(2L, (await admin.GetAsync(second, Ct))!.OrderingSequence);
            Assert.Equal(0, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct)); // K has a pending message now

            token = Guid.NewGuid();
            Assert.True(await store.MarkDeliveredAsync(Assert.Single(await store.ClaimAsync(Claim(token), Ct)).Id, token, Ct));
            Assert.Equal(1, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));
            Assert.Null(await LastSeqAsync(schema, "K"));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ordered.DeleteIdleOrderingKeysAsync(TimeSpan.FromSeconds(-1), 100, Ct));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }
}
