using System.Collections.Concurrent;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace DbRelay.IntegrationTests;

/// <summary>
/// ADR 0007 end to end: real dispatchers on several hosts, concurrent producers that write the same keys, and a handler that
/// fails some deliveries. Every key must be delivered one message at a time, in commit order.
/// </summary>
public sealed class OrderingTests(PostgreSqlFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Two_hosts_deliver_every_key_in_commit_order_with_retries_and_concurrent_producers()
    {
        const int HostCount = 2;
        const int Keys = 12;
        const int TransactionsPerProducer = 40;
        const int Producers = 4;

        await using var schema = await TestSchema.CreateAsync(fixture);
        var gate = new object();
        var inFlight = new HashSet<string>(StringComparer.Ordinal);
        var firstDeliveries = new ConcurrentDictionary<Guid, long>(); // message ID -> delivery order across all hosts
        var deliveryOrder = 0L;
        var unkeyedSeenWhileKeyBusy = 0;
        var violations = new ConcurrentQueue<string>();
        var failedOnce = new ConcurrentDictionary<Guid, bool>();

        async Task<DeliveryResult> HandleAsync(OutboxMessage message, CancellationToken ct)
        {
            if (message.OrderingKey is null)
            {
                lock (gate)
                {
                    if (inFlight.Count > 0)
                    {
                        unkeyedSeenWhileKeyBusy++; // unkeyed messages are not held back by busy keys
                    }
                }

                return DeliveryResult.Delivered();
            }

            lock (gate)
            {
                if (!inFlight.Add(message.OrderingKey))
                {
                    violations.Enqueue($"two messages of {message.OrderingKey} in flight at once");
                }
            }

            try
            {
                await Task.Delay(Random.Shared.Next(1, 8), ct);

                // About one message in ten fails once: the key must wait for its retry.
                if (message.Id.GetHashCode() % 10 == 0 && failedOnce.TryAdd(message.Id, true))
                {
                    return DeliveryResult.Retry("simulated broker failure", TimeSpan.FromMilliseconds(200));
                }

                firstDeliveries.TryAdd(message.Id, Interlocked.Increment(ref deliveryOrder));
                return DeliveryResult.Delivered();
            }
            finally
            {
                lock (gate)
                {
                    inFlight.Remove(message.OrderingKey);
                }
            }
        }

        var hosts = Enumerable.Range(0, HostCount).Select(h => RelayHost.Build(
            schema,
            $"dbrelay-it-order-{h}",
            HandleAsync,
            d =>
            {
                d.BatchSize = 20;
                d.MaxConcurrency = 8;
                d.WorkerId = $"it-order-{h}";
            },
            maxPoolSize: 12)).ToArray();

        await using var producer = schema.CreateProducer();
        var outbox = producer.GetRequiredService<IOutbox>();
        var expectedTotal = 0;
        try
        {
            foreach (var host in hosts)
            {
                await host.StartAsync(Ct);
            }

            // Every producer writes every key, so transactions for one key overlap and must queue on the key's lock.
            var enqueued = new ConcurrentBag<Guid>();
            await Task.WhenAll(Enumerable.Range(0, Producers).Select(p => Task.Run(
                async () =>
                {
                    for (var t = 0; t < TransactionsPerProducer; t++)
                    {
                        var key = $"order-{Random.Shared.Next(Keys)}";
                        await using var connection = await fixture.DataSource.OpenConnectionAsync(Ct);
                        await using var transaction = await connection.BeginTransactionAsync(Ct);
                        var events = Enumerable.Range(0, Random.Shared.Next(1, 4)).Select(i => new OrderPlaced(Guid.NewGuid(), (p * 1000) + (t * 10) + i, key));
                        foreach (var id in await outbox.EnqueueManyAsync(connection, transaction, events, new EnqueueOptions { OrderingKey = key }, Ct))
                        {
                            enqueued.Add(id);
                        }

                        enqueued.Add(await outbox.EnqueueAsync(transaction, new OrderPlaced(Guid.NewGuid(), -1, "unkeyed"), Ct));
                        await Task.Delay(Random.Shared.Next(0, 3), Ct); // keep the key locked for a moment
                        await transaction.CommitAsync(Ct);
                    }
                },
                Ct)));
            expectedTotal = enqueued.Count;

            await Wait.UntilAsync(
                async () => (await schema.CountByStatusAsync()).GetValueOrDefault(OutboxMessageStatus.Delivered) == expectedTotal,
                TimeSpan.FromMinutes(3),
                $"all {expectedTotal} messages delivered");
        }
        finally
        {
            foreach (var host in hosts)
            {
                await host.StopAsync(CancellationToken.None);
                host.Dispose();
            }
        }

        Assert.Empty(violations);
        Assert.True(failedOnce.Count > 0, "the test must exercise retries");

        // Per key, the first successful deliveries happen in sequence order, and the sequence is gap-free from 1.
        await using var check = await fixture.DataSource.OpenConnectionAsync(Ct);
        var rows = (await check.QueryAsync<(Guid Id, string Key, long Seq)>(
            $"SELECT id, ordering_key, ordering_seq FROM {schema.Outbox} WHERE ordering_key IS NOT NULL")).ToList();
        Assert.NotEmpty(rows);
        foreach (var group in rows.GroupBy(r => r.Key))
        {
            var bySequence = group.OrderBy(r => r.Seq).ToList();
            Assert.Equal(Enumerable.Range(1, bySequence.Count).Select(i => (long)i), bySequence.Select(r => r.Seq));
            var byDelivery = group.OrderBy(r => firstDeliveries[r.Id]).Select(r => r.Seq).ToList();
            Assert.Equal(bySequence.Select(r => r.Seq), byDelivery);
        }
    }
}
