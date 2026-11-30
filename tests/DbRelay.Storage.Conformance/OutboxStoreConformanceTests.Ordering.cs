using System.Data.Common;
using Xunit;

namespace DbRelay.Storage.Conformance;

/// <summary>
/// Per-key ordering (ADR 0007). These tests run only for stores that implement <see cref="IOrderedOutboxStore"/>; every built-in
/// provider does, so every provider's suite runs them.
/// </summary>
public abstract partial class OutboxStoreConformanceTests
{
    private static EnqueueOptions Key(string key) => new() { OrderingKey = key };

    private void RequireOrdering()
    {
        RequireDatabase();
        Assert.SkipWhen(Store is not IOrderedOutboxStore, "The store does not implement IOrderedOutboxStore.");
    }

    private IOrderedOutboxStore OrderedStore => (IOrderedOutboxStore)Store;

    [Fact]
    public async Task Ordering_key_and_sequence_are_stored_and_returned()
    {
        RequireOrdering();
        var first = await EnqueueStandaloneAsync(new TestMessage("a1"), Key("order-1"));
        var second = await EnqueueStandaloneAsync(new TestMessage("a2"), Key("order-1"));
        var other = await EnqueueStandaloneAsync(new TestMessage("b1"), Key("order-2"));
        var plain = await EnqueueStandaloneAsync(new TestMessage("n1"));

        var a1 = await Admin.GetAsync(first, Ct);
        var a2 = await Admin.GetAsync(second, Ct);
        var b1 = await Admin.GetAsync(other, Ct);
        var n1 = await Admin.GetAsync(plain, Ct);
        Assert.Equal(("order-1", 1L), (a1!.OrderingKey, a1.OrderingSequence!.Value));
        Assert.Equal(("order-1", 2L), (a2!.OrderingKey, a2.OrderingSequence!.Value));
        Assert.Equal(("order-2", 1L), (b1!.OrderingKey, b1.OrderingSequence!.Value));
        Assert.Null(n1!.OrderingKey);
        Assert.Null(n1.OrderingSequence);

        var claimed = (await ClaimAsync()).ToDictionary(m => m.Id);
        Assert.Equal("order-1", claimed[first].OrderingKey);
        Assert.Equal(1L, claimed[first].OrderingSequence);
        Assert.Null(claimed[plain].OrderingKey);

        var queried = await Admin.QueryAsync(new OutboxQuery { Take = 10 }, Ct);
        Assert.Equal("order-2", queried.Single(m => m.Id == other).OrderingKey);
    }

    [Fact]
    public async Task Ordering_claims_only_the_first_pending_message_of_each_key()
    {
        RequireOrdering();
        var a1 = await EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"));
        var a2 = await EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"));
        var a3 = await EnqueueStandaloneAsync(new TestMessage("a3"), Key("A"));
        var b1 = await EnqueueStandaloneAsync(new TestMessage("b1"), Key("B"));
        var n1 = await EnqueueStandaloneAsync(new TestMessage("n1"));
        var n2 = await EnqueueStandaloneAsync(new TestMessage("n2"));

        var token = Guid.NewGuid();
        var claimed = await ClaimAsync(token: token);
        Assert.Equal(new[] { a1, b1, n1, n2 }.Order(), claimed.Select(m => m.Id).Order());

        Assert.Empty(await ClaimAsync()); // a2 waits behind a1, which is still Processing

        Assert.True(await Store.MarkDeliveredAsync(a1, token, Ct));
        var next = Assert.Single(await ClaimAsync(token: token));
        Assert.Equal(a2, next.Id);
        Assert.Empty(await ClaimAsync());

        Assert.True(await Store.MarkDeliveredAsync(a2, token, Ct));
        Assert.Equal(a3, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_a_message_waiting_for_a_retry_holds_back_its_key()
    {
        RequireOrdering();
        var a1 = await EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"));
        await EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"));
        var token = Guid.NewGuid();
        Assert.Equal(a1, Assert.Single(await ClaimAsync(token: token)).Id);

        Assert.True(await Store.ScheduleRetryAsync(a1, token, TimeSpan.FromHours(1), "later", Ct));
        Assert.Empty(await ClaimAsync()); // a1 is not due, and a2 must not overtake it

        var retried = Guid.NewGuid();
        await ExpireAsync(Schema, a1); // a1 becomes due again
        var again = Assert.Single(await ClaimAsync(token: retried));
        Assert.Equal(a1, again.Id);
        Assert.Equal(2, again.AttemptCount);
    }

    [Fact]
    public async Task Ordering_a_dead_lettered_message_releases_its_key()
    {
        RequireOrdering();
        var a1 = await EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"));
        var a2 = await EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"));
        var token = Guid.NewGuid();
        Assert.Equal(a1, Assert.Single(await ClaimAsync(token: token)).Id);

        Assert.True(await Store.MarkDeadLetteredAsync(a1, token, "poison", Ct));
        Assert.Equal(a2, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_an_expired_lease_or_a_release_keeps_the_order()
    {
        RequireOrdering();
        var a1 = await EnqueueStandaloneAsync(new TestMessage("a1"), Key("A"));
        await EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"));

        Assert.Equal(a1, Assert.Single(await ClaimAsync()).Id);
        await ExpireAsync(Schema, a1); // the worker died: a1's lease expires
        var token = Guid.NewGuid();
        Assert.Equal(a1, Assert.Single(await ClaimAsync(token: token)).Id);

        Assert.True(await Store.ReleaseAsync(a1, token, Ct)); // graceful shutdown hands a1 back
        Assert.Equal(a1, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_a_scheduled_message_holds_back_its_key_until_it_is_due()
    {
        RequireOrdering();
        var later = await EnqueueStandaloneAsync(new TestMessage("a1"), new EnqueueOptions { OrderingKey = "A", Delay = TimeSpan.FromHours(1) });
        var a2 = await EnqueueStandaloneAsync(new TestMessage("a2"), Key("A"));
        var b1 = await EnqueueStandaloneAsync(new TestMessage("b1"), Key("B"));

        Assert.Equal(b1, Assert.Single(await ClaimAsync()).Id);

        await ExpireAsync(Schema, later); // a1 becomes due
        var token = Guid.NewGuid();
        Assert.Equal(later, Assert.Single(await ClaimAsync(token: token)).Id);
        Assert.True(await Store.MarkDeliveredAsync(later, token, Ct));
        Assert.Equal(a2, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_EnqueueMany_orders_the_messages_of_one_call_in_list_order()
    {
        RequireOrdering();
        await using var connection = await OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync(Ct);
        var ids = await Outbox.EnqueueManyAsync(
            connection, transaction, [new TestMessage("m1"), new TestMessage("m2"), new TestMessage("m3")], Key("K"), Ct);
        await transaction.CommitAsync(Ct);

        for (var i = 0; i < ids.Count; i++)
        {
            Assert.Equal(i + 1, (await Admin.GetAsync(ids[i], Ct))!.OrderingSequence);
        }

        var token = Guid.NewGuid();
        foreach (var expected in ids)
        {
            var message = Assert.Single(await ClaimAsync(token: token));
            Assert.Equal(expected, message.Id);
            Assert.True(await Store.MarkDeliveredAsync(message.Id, token, Ct));
        }

        Assert.Empty(await ClaimAsync());
    }

    [Fact]
    public async Task Ordering_overlapping_transactions_for_one_key_are_ordered_by_commit()
    {
        RequireOrdering();
        await using var first = await OpenConnectionAsync();
        await using var second = await OpenConnectionAsync();
        await using var firstTransaction = await first.BeginTransactionAsync(Ct);
        await using var secondTransaction = await second.BeginTransactionAsync(Ct);

        var firstId = await Outbox.EnqueueAsync(first, firstTransaction, new TestMessage("first"), Key("K"), Ct);

        // The second transaction must wait for the key until the first one ends.
        var secondEnqueue = Outbox.EnqueueAsync(second, secondTransaction, new TestMessage("second"), Key("K"), Ct);
        var finished = await Task.WhenAny(secondEnqueue, Task.Delay(TimeSpan.FromSeconds(1), Ct));
        Assert.NotSame(secondEnqueue, finished);

        await firstTransaction.CommitAsync(Ct);
        var secondId = await secondEnqueue.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await secondTransaction.CommitAsync(Ct);

        Assert.Equal(1L, (await Admin.GetAsync(firstId, Ct))!.OrderingSequence);
        Assert.Equal(2L, (await Admin.GetAsync(secondId, Ct))!.OrderingSequence);
        Assert.Equal(firstId, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_a_rolled_back_enqueue_leaves_no_gap_in_its_key()
    {
        RequireOrdering();
        await using var first = await OpenConnectionAsync();
        await using var second = await OpenConnectionAsync();
        await using var firstTransaction = await first.BeginTransactionAsync(Ct);
        await using var secondTransaction = await second.BeginTransactionAsync(Ct);

        await Outbox.EnqueueAsync(first, firstTransaction, new TestMessage("rolled back"), Key("K"), Ct);
        var secondEnqueue = Outbox.EnqueueAsync(second, secondTransaction, new TestMessage("kept"), Key("K"), Ct);
        await Task.Delay(TimeSpan.FromMilliseconds(300), Ct);

        await firstTransaction.RollbackAsync(Ct);
        var kept = await secondEnqueue.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await secondTransaction.CommitAsync(Ct);

        Assert.Equal(1L, (await Admin.GetAsync(kept, Ct))!.OrderingSequence);
        Assert.Equal(kept, Assert.Single(await ClaimAsync()).Id);
    }

    [Fact]
    public async Task Ordering_concurrent_workers_deliver_each_key_in_order_one_at_a_time()
    {
        RequireOrdering();
        const int Keys = 5;
        const int PerKey = 8;
        var expected = new Dictionary<string, List<Guid>>();
        for (var k = 0; k < Keys; k++)
        {
            await using var connection = await OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            var messages = Enumerable.Range(0, PerKey).Select(i => new TestMessage($"k{k}-{i}"));
            expected[$"key-{k}"] = [.. await Outbox.EnqueueManyAsync(connection, transaction, messages, Key($"key-{k}"), Ct)];
            await transaction.CommitAsync(Ct);
        }

        var gate = new object();
        var inFlight = new HashSet<string>(StringComparer.Ordinal);
        var claimedOrder = expected.Keys.ToDictionary(k => k, _ => new List<Guid>(), StringComparer.Ordinal);
        var delivered = 0;
        var violations = new List<string>();

        async Task WorkerAsync()
        {
            var idle = 0;
            while (Volatile.Read(ref delivered) < Keys * PerKey && idle < 200)
            {
                var token = Guid.NewGuid();
                var batch = await ClaimAsync(batchSize: 3, token: token);
                if (batch.Count == 0)
                {
                    idle++;
                    await Task.Delay(10, Ct);
                    continue;
                }

                idle = 0;
                foreach (var message in batch)
                {
                    lock (gate)
                    {
                        if (!inFlight.Add(message.OrderingKey!))
                        {
                            violations.Add($"two messages of {message.OrderingKey} in flight");
                        }

                        claimedOrder[message.OrderingKey!].Add(message.Id);
                    }
                }

                foreach (var message in batch)
                {
                    lock (gate)
                    {
                        inFlight.Remove(message.OrderingKey!); // before the acknowledgement, which is what releases the key
                    }

                    Assert.True(await Store.MarkDeliveredAsync(message.Id, token, Ct));
                    Interlocked.Increment(ref delivered);
                }
            }
        }

        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(WorkerAsync, Ct)));

        Assert.Empty(violations);
        Assert.Equal(Keys * PerKey, delivered);
        foreach (var (key, ids) in expected)
        {
            Assert.Equal(ids, claimedOrder[key]);
        }
    }

    [Fact]
    public async Task Ordering_DeleteIdleOrderingKeys_removes_only_keys_without_pending_or_processing_messages()
    {
        RequireOrdering();
        var done = await EnqueueStandaloneAsync(new TestMessage("done"), Key("done"));
        await EnqueueStandaloneAsync(new TestMessage("pending"), Key("pending"));
        var dead = await EnqueueStandaloneAsync(new TestMessage("dead"), Key("dead"));
        var token = Guid.NewGuid();
        var claimed = await ClaimAsync(token: token);
        Assert.True(await Store.MarkDeliveredAsync(done, token, Ct));
        Assert.True(await Store.MarkDeadLetteredAsync(dead, token, "poison", Ct));
        var pending = claimed.Single(m => m.OrderingKey == "pending").Id;
        Assert.True(await Store.ReleaseAsync(pending, token, Ct));

        Assert.Equal(0, await OrderedStore.DeleteIdleOrderingKeysAsync(TimeSpan.FromHours(1), 100, Ct)); // used too recently
        Assert.Equal(2, await OrderedStore.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));         // "done" and "dead"
        Assert.Equal(0, await OrderedStore.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));

        // A deleted key starts again at 1 and is not held back by its delivered history.
        var again = await EnqueueStandaloneAsync(new TestMessage("again"), Key("done"));
        Assert.Equal(1L, (await Admin.GetAsync(again, Ct))!.OrderingSequence);
        Assert.Contains(again, (await ClaimAsync()).Select(m => m.Id));
    }

    [Fact]
    public async Task Ordering_idle_key_cleanup_racing_keyed_enqueues_keeps_every_key_in_order()
    {
        // Review KO-01. The cleanup must never delete a key whose message committed after the cleanup's snapshot but before it
        // locked the key row. If it did, the key would restart at 1 and the next message would be delivered before that one.
        // Each producer owns one key, so its call order is the key's commit order. It enqueues two messages into an idle key,
        // while a cleanup with zero retention runs in a tight loop, then waits for both to be delivered.
        RequireOrdering();
        const int Keys = 4;
        var keys = Enumerable.Range(0, Keys).Select(k => $"race-{k}").ToArray();
        var enqueued = keys.ToDictionary(k => k, _ => new List<Guid>(), StringComparer.Ordinal);
        var claimedOrder = keys.ToDictionary(k => k, _ => new List<Guid>(), StringComparer.Ordinal);
        var deliveredSignal = keys.ToDictionary(k => k, _ => new SemaphoreSlim(0), StringComparer.Ordinal);
        var gate = new object();
        var keysDeleted = 0;
        var producing = Keys;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        stop.CancelAfter(TimeSpan.FromSeconds(3));

        async Task ProduceAsync(string key)
        {
            try
            {
                while (!stop.IsCancellationRequested)
                {
                    // Not cancellable mid-call: a cancelled enqueue might or might not have committed.
                    enqueued[key].Add(await EnqueueStandaloneAsync(new TestMessage("a"), Key(key)));
                    enqueued[key].Add(await EnqueueStandaloneAsync(new TestMessage("b"), Key(key)));
                    for (var i = 0; i < 2; i++)
                    {
                        if (!await deliveredSignal[key].WaitAsync(TimeSpan.FromSeconds(15), Ct))
                        {
                            return; // a message is stuck; the assertions below report it
                        }
                    }
                }
            }
            finally
            {
                Interlocked.Decrement(ref producing);
            }
        }

        async Task ConsumeAsync()
        {
            var idle = 0;
            while (Volatile.Read(ref producing) > 0 || idle < 20)
            {
                var token = Guid.NewGuid();
                var batch = await ClaimAsync(batchSize: 10, token: token);
                if (batch.Count == 0)
                {
                    idle++;
                    await Task.Delay(5, Ct);
                    continue;
                }

                idle = 0;
                foreach (var message in batch)
                {
                    lock (gate)
                    {
                        claimedOrder[message.OrderingKey!].Add(message.Id);
                    }

                    Assert.True(await Store.MarkDeliveredAsync(message.Id, token, Ct));
                    deliveredSignal[message.OrderingKey!].Release();
                }
            }
        }

        async Task CleanUpAsync()
        {
            while (!stop.IsCancellationRequested)
            {
                Interlocked.Add(ref keysDeleted, await OrderedStore.DeleteIdleOrderingKeysAsync(TimeSpan.Zero, 100, Ct));
            }
        }

        await Task.WhenAll(
            keys.Select(k => Task.Run(() => ProduceAsync(k), Ct))
                .Append(Task.Run(CleanUpAsync, Ct))
                .Append(Task.Run(ConsumeAsync, Ct))
                .Append(Task.Run(ConsumeAsync, Ct)));

        Assert.True(keysDeleted > 0, "The cleanup never deleted an idle key, so the race was not exercised.");
        foreach (var key in keys)
        {
            Assert.Equal(enqueued[key], claimedOrder[key]);
        }

        foreach (var signal in deliveredSignal.Values)
        {
            signal.Dispose();
        }
    }

    [Fact]
    public async Task Ordering_EnsureCreated_is_still_idempotent_with_ordering_objects()
    {
        RequireOrdering();
        await SchemaManager.EnsureCreatedAsync(Ct);
        await SchemaManager.EnsureCreatedAsync(Ct);
        var id = await EnqueueStandaloneAsync(new TestMessage("after"), Key("K"));
        Assert.Equal(1L, (await Admin.GetAsync(id, Ct))!.OrderingSequence);
    }
}
