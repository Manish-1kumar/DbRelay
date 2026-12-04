using System.Data.Common;
using System.Diagnostics;
using Dapper;
using DbRelay.MySql.Internal;
using DbRelay.Storage;
using DbRelay.Storage.Conformance;
using Microsoft.Extensions.DependencyInjection;
using static DbRelay.MySql.Tests.MySqlTestHelpers;

namespace DbRelay.MySql.Tests;

/// <summary>
/// Per-key ordering (ADR 0007) behaviour specific to MySQL and MariaDB, beyond the conformance suite: inserts without a caller
/// transaction, the claim's consistent-read head check and its re-check, key comparison by the column collation, and key cleanup.
/// </summary>
public sealed class MySqlOrderingTests(MySqlFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    private static EnqueueOptions Key(string key) => new() { OrderingKey = key };

    private async Task<(ServiceProvider Services, string Schema)> CreateAsync()
    {
        var schema = NewSchemaName();
        await CreateSchemaAsync(fixture, schema);
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseMySql(fixture.ConnectionString, o => o.Schema = schema);
            relay.DisableDispatcher();
        });
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        return (provider, schema);
    }

    private static OutboxRecord Record(string? key, Guid? id = null) => new()
    {
        Id = id ?? Guid.NewGuid(),
        MessageType = "mysql.ordering",
        Payload = "{}"u8.ToArray(),
        ContentType = "application/json",
        OrderingKey = key,
    };

    private static ClaimRequest Claim(Guid? token = null) => new(100, TimeSpan.FromMinutes(5), token ?? Guid.NewGuid(), "mysql-ordering");

    private async Task<long> CountAsync(string schema, string table)
    {
        await using var connection = await fixture.OpenAsync();
        return await connection.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM {Quote(schema)}.{Quote(table)}");
    }

    // ---- Inserts without a caller transaction ---------------------------------------------------------------------------

    [Fact]
    public async Task A_keyed_enqueue_without_a_transaction_commits_on_its_own_and_leaves_the_session_as_it_was()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            var admin = services.GetRequiredService<IOutboxAdmin>();
            await using var connection = await fixture.OpenAsync();
            await connection.ExecuteAsync("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ");

            var ids = await outbox.EnqueueManyAsync(connection, null, [new TestMessage("1"), new TestMessage("2"), new TestMessage("3")], Key("K"), Ct);

            // Committed: another session sees the rows, in list order.
            Assert.Equal(3, await CountAsync(schema, "outbox_messages"));
            for (var i = 0; i < ids.Count; i++)
            {
                Assert.Equal(i + 1, (await admin.GetAsync(ids[i], Ct))!.OrderingSequence);
            }

            // DbRelay's transaction is over, and the session's own isolation level is unchanged (MY-04).
            Assert.Equal("REPEATABLE-READ", await IsolationAsync(connection));
            Assert.False(await InTransactionAsync(connection));

            var next = await outbox.EnqueueAsync(connection, null, new TestMessage("4"), Key("K"), Ct);
            Assert.Equal(4L, (await admin.GetAsync(next, Ct))!.OrderingSequence);
            Assert.False(await InTransactionAsync(connection));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Theory]
    [InlineData("START TRANSACTION")]
    [InlineData("SET autocommit = 0")]
    public async Task A_keyed_enqueue_without_a_transaction_is_rejected_while_one_is_in_progress_and_never_commits_it(string begin)
    {
        // Invariant 1: DbRelay must not begin its own transaction over one the caller began in SQL, because START TRANSACTION
        // would commit the caller's work implicitly.
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            await using var connection = await fixture.OpenAsync();
            await connection.ExecuteAsync($"CREATE TABLE {Quote(schema)}.orders (id CHAR(36) NOT NULL PRIMARY KEY, note TEXT NOT NULL) ENGINE = InnoDB");
            await connection.ExecuteAsync(begin);
            await connection.ExecuteAsync($"INSERT INTO {Quote(schema)}.orders (id, note) VALUES (UUID(), 'business data')");

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                outbox.EnqueueAsync(connection, null, new TestMessage("keyed"), Key("K"), Ct));
            Assert.Contains("Pass that transaction", ex.Message, StringComparison.Ordinal);

            // The caller's transaction is still open and uncommitted: other sessions do not see its row, and it rolls back.
            Assert.Equal(0, await CountAsync(schema, "orders"));
            Assert.True(await InTransactionAsync(connection));
            await connection.ExecuteAsync("ROLLBACK");
            await connection.ExecuteAsync("SET autocommit = 1");
            Assert.Equal(0, await connection.ExecuteScalarAsync<long>($"SELECT COUNT(*) FROM {Quote(schema)}.orders"));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages"));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages_keys"));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task A_keyed_enqueue_without_the_connections_MySqlTransaction_is_rejected_and_the_transaction_still_works()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            await using var connection = await fixture.OpenAsync();
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                outbox.EnqueueAsync(connection, null, new TestMessage("not passed"), Key("K"), Ct));
            Assert.Contains("Pass that transaction", ex.Message, StringComparison.Ordinal);

            var id = await outbox.EnqueueAsync(transaction, new TestMessage("passed"), Key("K"), Ct);
            await transaction.CommitAsync(Ct);
            Assert.Equal(1L, (await services.GetRequiredService<IOutboxAdmin>().GetAsync(id, Ct))!.OrderingSequence);
            Assert.Equal(1, await CountAsync(schema, "outbox_messages"));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task A_failed_keyed_insert_leaves_no_key_behind_and_a_committed_gap_blocks_nothing()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            var first = Record("K");
            List<OutboxRecord> duplicate = [first, Record("K", first.Id)]; // the rows fail after the key was upserted

            // Without a transaction and standalone, DbRelay's own transaction rolls the key back with the rows.
            await using (var connection = await fixture.OpenAsync())
            {
                await Assert.ThrowsAnyAsync<DbException>(() => store.InsertAsync(connection, null, duplicate, Ct));
                Assert.False(await InTransactionAsync(connection));
            }

            await Assert.ThrowsAnyAsync<DbException>(() => store.InsertStandaloneAsync(duplicate, Ct));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages_keys"));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages"));

            // In the caller's transaction, a caller that commits after the failure keeps the key's increment: a gap, never a block.
            await using (var connection = await fixture.OpenAsync())
            {
                await using var transaction = await connection.BeginTransactionAsync(Ct);
                await Assert.ThrowsAnyAsync<DbException>(() => store.InsertAsync(connection, transaction, duplicate, Ct));
                await transaction.CommitAsync(Ct);
            }

            var next = Record("K");
            await store.InsertStandaloneAsync([next], Ct);
            Assert.Equal(3L, (await store.GetAsync(next.Id, Ct))!.OrderingSequence);
            Assert.Equal(next.Id, Assert.Single(await store.ClaimAsync(Claim(), Ct)).Id);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    // ---- Claims -----------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_head_check_sees_an_earlier_message_that_another_transaction_has_locked()
    {
        // The head check must read committed rows without locks: if SKIP LOCKED applied to it, the locked a1 would be skipped and
        // a2 claimed out of order; if it locked, the claim would wait for the other transaction.
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            var store = services.GetRequiredService<IOutboxStore>();
            var a1 = await outbox.EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"), Ct);
            await outbox.EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"), Ct);
            var b1 = await outbox.EnqueueStandaloneAsync(new TestMessage("b1"), Key("B"), Ct);

            await using var locker = await fixture.OpenAsync();
            await using var lockTransaction = await locker.BeginTransactionAsync(Ct);
            await locker.ExecuteAsync(
                $"SELECT id FROM {Quote(schema)}.outbox_messages WHERE id = UNHEX(@Id) FOR UPDATE", new { Id = Hex(a1) }, lockTransaction);

            var stopwatch = Stopwatch.StartNew();
            var claimed = await store.ClaimAsync(Claim(), Ct);
            stopwatch.Stop();
            Assert.Equal(b1, Assert.Single(claimed).Id); // a1 is skipped as locked, and a2 still waits behind it
            Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(5), $"The claim waited {stopwatch.Elapsed.TotalMilliseconds:0} ms for a lock.");

            await lockTransaction.RollbackAsync(Ct);
            Assert.Equal(a1, Assert.Single(await store.ClaimAsync(Claim(), Ct)).Id);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task The_lease_rechecks_the_head_after_the_candidates_are_locked()
    {
        // Step 1 picked a2 as the head of A. Before the lease, an earlier message of A becomes pending again (a dead letter is
        // requeued), so the lease must not take a2. This statement reads the table it updates, which MySQL allows only through a
        // materialized derived table (error 1093 otherwise).
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            var store = (MySqlOutboxStore)services.GetRequiredService<IOutboxStore>();
            var a1 = await outbox.EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"), Ct);
            var a2 = await outbox.EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"), Ct);
            var token = Guid.NewGuid();
            Assert.Equal(a1, Assert.Single(await store.ClaimAsync(Claim(token), Ct)).Id);
            Assert.True(await store.MarkDeadLetteredAsync(a1, token, "poison", Ct)); // a2 is now the head of A
            var plain = await outbox.EnqueueStandaloneAsync(new TestMessage("no key"), cancellationToken: Ct);

            store.ClaimTestPause = TimeSpan.FromSeconds(2);
            IReadOnlyList<OutboxMessageDetails> leased;
            try
            {
                var claim = store.ClaimAsync(Claim(), Ct); // locks a2 and the unkeyed message, then pauses
                await Task.Delay(TimeSpan.FromMilliseconds(500), Ct);
                Assert.True(await store.RequeueAsync(a1, Ct)); // not locked by the claim: a dead letter is not a candidate
                leased = await claim;
            }
            finally
            {
                store.ClaimTestPause = TimeSpan.Zero;
            }

            Assert.Equal(plain, Assert.Single(leased).Id);
            Assert.Equal(0, (await store.GetAsync(a2, Ct))!.AttemptCount);
            Assert.Equal(a1, Assert.Single(await store.ClaimAsync(Claim(), Ct)).Id);
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task Keys_are_one_key_when_the_column_collation_says_so_and_one_call_may_carry_several()
    {
        // utf8mb4_bin is a PAD SPACE collation: "k" and "k " are the same key row and the same key in the head check, so the store
        // groups them too, rather than giving both the same numbers. Rows still store the key they were given.
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var store = services.GetRequiredService<IOutboxStore>();
            var k1 = Record("k");
            var k2 = Record("k ");
            var none = Record(null);
            var j1 = Record("j");
            var k3 = Record("k");
            await store.InsertStandaloneAsync([k1, k2, none, j1, k3], Ct);
            var k4 = Record("k  ");
            await store.InsertStandaloneAsync([k4], Ct);

            async Task<(string? Key, long? Sequence)> StoredAsync(OutboxRecord record) =>
                (await store.GetAsync(record.Id, Ct)) is { } details ? (details.OrderingKey, details.OrderingSequence) : default;
            Assert.Equal(("k", 1L), await StoredAsync(k1));
            Assert.Equal(("k ", 2L), await StoredAsync(k2));
            Assert.Equal(("k", 3L), await StoredAsync(k3));
            Assert.Equal(("k  ", 4L), await StoredAsync(k4));
            Assert.Equal(("j", 1L), await StoredAsync(j1));
            Assert.Equal((null, null), await StoredAsync(none));
            Assert.Equal(2, await CountAsync(schema, "outbox_messages_keys"));

            var claimed = await store.ClaimAsync(Claim(), Ct);
            Assert.Equal(new[] { k1.Id, none.Id, j1.Id }.Order(), claimed.Select(m => m.Id).Order());
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    // ---- Key cleanup ------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Idle_key_cleanup_skips_a_key_an_enqueuer_holds_without_waiting()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var outbox = services.GetRequiredService<IOutbox>();
            var store = services.GetRequiredService<IOutboxStore>();
            var ordered = (IOrderedOutboxStore)store;
            async Task DeliverAllAsync()
            {
                var token = Guid.NewGuid();
                foreach (var message in await store.ClaimAsync(Claim(token), Ct))
                {
                    Assert.True(await store.MarkDeliveredAsync(message.Id, token, Ct));
                }
            }

            await outbox.EnqueueStandaloneAsync(new TestMessage("old"), Key("K"), Ct);
            await DeliverAllAsync(); // K is idle now

            await using (var connection = await fixture.OpenAsync())
            {
                await using var transaction = await connection.BeginTransactionAsync(Ct);
                await outbox.EnqueueAsync(connection, transaction, new TestMessage("new"), Key("K"), Ct); // holds K's row lock

                var stopwatch = Stopwatch.StartNew();
                Assert.Equal(0, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));
                stopwatch.Stop();
                Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(5), $"The cleanup waited {stopwatch.Elapsed.TotalMilliseconds:0} ms for a lock.");
                await transaction.CommitAsync(Ct);
            }

            Assert.Equal(0, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct)); // K has a pending message
            await DeliverAllAsync();
            Assert.Equal(1, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages_keys"));

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ordered.DeleteIdleOrderingKeysAsync(TimeSpan.FromTicks(-1), 1, Ct));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => ordered.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 0, Ct));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }

    [Fact]
    public async Task Idle_key_cleanup_deletes_in_bounded_chunks()
    {
        RequireDatabase();
        var (services, schema) = await CreateAsync();
        await using var _ = services;
        try
        {
            var ordered = (IOrderedOutboxStore)services.GetRequiredService<IOutboxStore>();
            await using (var connection = await fixture.OpenAsync())
            {
                // More idle keys than one chunk (MySqlOutboxSql.MaxKeysPerDelete).
                var rows = string.Join(", ", Enumerable.Range(0, 600).Select(i => $"('key-{i}', 1, UTC_TIMESTAMP(6) - INTERVAL 1 DAY)"));
                await connection.ExecuteAsync($"INSERT INTO {Quote(schema)}.outbox_messages_keys (ordering_key, last_seq, updated_at) VALUES {rows}");
            }

            Assert.Equal(500, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.FromHours(1), 500, Ct));
            Assert.Equal(100, await ordered.DeleteIdleOrderingKeysAsync(TimeSpan.FromHours(1), 500, Ct));
            Assert.Equal(0, await CountAsync(schema, "outbox_messages_keys"));
        }
        finally
        {
            await DropSchemaAsync(fixture, schema);
        }
    }
}
