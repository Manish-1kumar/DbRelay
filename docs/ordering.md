# Per-key ordering

Available from DbRelay 0.4.0, on every provider. The design is in [ADR 0007](decisions/0007-per-key-ordering.md).

By default DbRelay delivers messages in parallel, with no ordering guarantee. That is usually what you want: it is fast, and
most receivers do not care. Sometimes the order matters for one entity. `OrderShipped` must not arrive before `OrderCreated`
for the same order, but different orders can go in any order.

Give those messages the same **ordering key**:

```csharp
var key = $"order-{order.Id}";

await outbox.EnqueueAsync(transaction, new OrderCreated(order.Id), new EnqueueOptions { OrderingKey = key }, ct);
// ... later, in another transaction ...
await outbox.EnqueueAsync(transaction, new OrderShipped(order.Id), new EnqueueOptions { OrderingKey = key }, ct);
```

Your delivery handler can read the key from `OutboxMessage.OrderingKey`.

## The guarantee

> A message with an ordering key is not handed to your delivery handler until every earlier message with the same key has
> been delivered or dead-lettered. "Earlier" means its transaction committed earlier.

In practice:

- **One message per key at a time.**
  - Messages with the same key are delivered one after another.
  - Different keys, and messages without a key, are still delivered in parallel by all your workers.
- **Commit order, not call order.**
  - If two transactions enqueue for the same key at the same time, the second one waits for the first to commit or roll
    back.
  - The messages are then delivered in the order the transactions committed.
  - A rolled-back transaction leaves no gap.
- **Retries hold the key.**
  - If the first message of a key fails and is scheduled for a retry, the rest of that key waits for it.
  - Other keys are not affected.
- **Dead letters release the key.**
  - A message that keeps failing is dead-lettered, and the next message of its key continues.
  - If you later requeue the dead letter, it is delivered after messages that came behind it, so out of order.
- **Scheduled messages hold the key.** A keyed message with `DeliverAt` or `Delay` makes the later messages of its key wait
  until it is due and delivered.
- **Still at-least-once.**
  - After a crash, a message can be delivered again, so a receiver may see `A, A, B`.
  - It never sees `B` for the first time before `A` has been delivered.
  - Keep your receiver idempotent: deduplicate on `OutboxMessage.Id`.

`EnqueueManyAsync` gives the key to every message in the call, and they are delivered in list order:

```csharp
await outbox.EnqueueManyAsync(transaction, [created, paid, shipped], new EnqueueOptions { OrderingKey = key }, ct);
```

## Choosing keys

- **Use the ID of the thing whose events must stay in order**, such as an order, customer or account. A key is 1 to 256
  characters.
- **A key is a unit of serialization.** A single key that every message shares turns your outbox into one queue that
  delivers one message at a time. Use many small keys, not a few big ones.
- **Use the same spelling every time.** The database compares keys with its collation, so on SQL Server's default
  case-insensitive collation `Order-1` and `order-1` are the same key. That makes ordering stricter, never wrong.

## Things to know

- **Locks.**
  - Enqueuing with a key locks that key until your transaction ends.
  - Two transactions that enqueue keys `A` then `B`, and `B` then `A`, can deadlock. The database then picks one as the
    victim, and it gets the normal deadlock error.
  - Enqueue keys in a consistent order, for example sorted, when one transaction uses several.
- **Throughput.**
  - A key delivers one message at a time, so it can never go faster than your handler's latency.
  - A key with a large backlog, for example because its receiver is down, makes every claim slower until its first message
    is delivered or dead-lettered.
  - Measured with 10,000 messages behind one stuck key, a claim of 100 took about 430 ms on PostgreSQL and 240 ms on SQL
    Server, against about 17 ms without keys ([benchmarks](benchmarks.md#4-per-key-ordering-claim-cost-with-a-stuck-key-adr-0007-2026-11-29)).
  - Keep retry limits such that a permanently failing message dead-letters, which releases its key.
- **The provider must support keys.** All built-in providers do. A custom storage provider that does not implement
  `IOrderedOutboxStore` throws `NotSupportedException` when a key is used, so a key is never ignored silently.
- **Key cleanup.** Each key has a small row in the `{table}_keys` table. The maintenance service deletes keys that have
  been idle for longer than `DeliveredRetention`.

## Upgrading from 0.3 or earlier

- **0.4.0 needs schema version 2, even if you never use a key**, because the claim statement reads the new columns.
  - **If you call `EnsureCreatedAsync()` at startup**, as the quick start does, there is nothing to do. It adds the new
    columns, index and table, keeps every existing row, and records version 2.
  - **If you apply `GetCreateScript()` with a migration tool**, run the new script before you deploy 0.4.0. It is idempotent
    and only adds objects.
- **Upgrade every dispatcher before you enqueue keyed messages.** A 0.3 dispatcher does not know about keys and would
  deliver them out of order. 0.3 applications that only enqueue are safe.
- **Large tables.** Building the new index can block writes while it runs. On a large table, create it online first, with
  the same name and definition as in the script. `EnsureCreatedAsync` then skips it.
  - PostgreSQL: `CREATE INDEX CONCURRENTLY`.
  - SQL Server Enterprise: `WITH (ONLINE = ON)`.
