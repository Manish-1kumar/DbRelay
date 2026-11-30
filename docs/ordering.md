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
  - If you later requeue the dead letter, it is out of order: it is delivered after the messages that came behind it.
  - A requeued message keeps its original sequence number. It becomes the first message of its key again, so the key's
    later Pending messages wait until it is delivered or dead-lettered once more.
  - If the key was cleaned up in the meantime (see "Key cleanup" below), the requeued message and the key's new messages
    are not ordered relative to each other.
- **Scheduled messages hold the key.** A keyed message with `DeliverAt` or `Delay` makes the later messages of its key wait
  until it is due and delivered.
- **Still at-least-once.**
  - After a crash, a message can be delivered again, so a receiver may see `A, A, B`.
  - A handler that runs longer than its lease can also produce `A, B, A`. Another worker claims `A` again and delivers it,
    then `B` follows, and then the first, slow delivery of `A` arrives. Keep `DeliveryTimeout` well below `LeaseDuration`.
  - It never sees `B` for the first time before `A` has been delivered or dead-lettered.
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
- **Isolation levels.** At READ COMMITTED, the default, two transactions that use one key at the same time simply wait for
  each other. At stricter levels, one of them can fail instead. Retry the whole transaction:
  - PostgreSQL at `REPEATABLE READ` or `SERIALIZABLE`: error `40001`, a serialization failure.
  - SQL Server at `SNAPSHOT`: error 3960 or 51001. See [docs/sqlserver.md](sqlserver.md).
  - MariaDB 11.8 and later, whose `innodb_snapshot_isolation` is on by default, at `REPEATABLE READ`: error 1020.
- **Throughput.**
  - A key delivers one message at a time. When one is acknowledged, the next message of its key is claimed on the
    dispatcher's next poll.
  - When a claim returns fewer messages than `BatchSize`, the dispatcher waits `PollingInterval` (1 second by default)
    before claiming again.
  - So a key's backlog drains at about one message per `PollingInterval` for each dispatcher instance, not at your
    handler's speed. Lower `PollingInterval` if one key must drain faster.
  - A key with a large backlog, for example because its receiver is down, makes every claim slower until its first message
    is delivered or dead-lettered.
  - Measured with 10,000 messages behind one stuck key, a claim of 100 took about 430 ms on PostgreSQL and 240 ms on SQL
    Server, against about 17 ms without keys ([benchmarks](benchmarks.md#4-per-key-ordering-claim-cost-with-a-stuck-key-adr-0007-2026-11-29)).
  - Keep retry limits such that a permanently failing message dead-letters, which releases its key.
- **The provider must support keys.** All built-in providers do. A custom storage provider that does not implement
  `IOrderedOutboxStore` throws `NotSupportedException` when a key is used, so a key is never ignored silently.
- **Key cleanup.**
  - Each key has a small row in the `{table}_keys` table.
  - The maintenance service deletes keys that have been idle for longer than `DeliveredRetention`, in batches, and catches up
    the same way it does for delivered messages. It logs events 1103 and 1104.
  - A key is never deleted while it has a Pending or Processing message.
- **Table names.** Don't give a second outbox table in the same schema the name `{table}_keys`, for example `orders` and
  `orders_keys`. The second table's name is already taken by the first table's key table.

## Upgrading from 0.3 or earlier

- **0.4.0 needs schema version 2, even if you never use a key**, because the claim statement reads the new columns.
  - **If you call `EnsureCreatedAsync()` at startup**, as the quick start does, there is nothing to do. It adds the new
    columns, index and table, keeps every existing row, and records version 2.
  - **If you apply `GetCreateScript()` with a migration tool**, run the new script before you deploy 0.4.0. It is idempotent
    and only adds objects.
- **Upgrade every dispatcher before you enqueue keyed messages.** A 0.3 dispatcher does not know about keys and would
  deliver them out of order. 0.3 applications that only enqueue are safe.
- **Large or busy tables: prepare the schema before you deploy.**
  - **Why:** `EnsureCreatedAsync` adds the two columns and builds the ordering index in one transaction, with your
    `CommandTimeout` (30 s by default).
    - On a large table, the index build can take longer than that. The upgrade then rolls back, and every startup fails
      the same way. 0.4.0 can't run on a version 1 schema, so that blocks the deployment.
    - On PostgreSQL and SQL Server, the column change also holds a lock that blocks reads, not only writes, until the index
      is built.
  - **How:** run the three steps below yourself, during a quiet period. Take the exact names and definitions from your
    `GetCreateScript()` output. `EnsureCreatedAsync` then skips everything that exists, and only creates the small key
    table and records version 2.

    1. **Add the two nullable columns.** This changes only the catalog; no rows are rewritten. It still needs a short
       exclusive lock, so set a lock timeout and retry if it expires:
       - PostgreSQL: `SET lock_timeout = '5s';` before the `ALTER TABLE`.
       - Oracle: `ALTER SESSION SET DDL_LOCK_TIMEOUT = 30;`. Without it, the DDL fails at once with ORA-00054 while any
         transaction has an uncommitted enqueue.
    2. **Build the ordering index online:**
       - PostgreSQL: `CREATE INDEX CONCURRENTLY`, with the script's name, columns and `WHERE` clause.
       - SQL Server Enterprise and Azure SQL: `WITH (ONLINE = ON)`. On other editions, build it in a maintenance window.
       - Oracle Enterprise Edition: `CREATE INDEX ... ONLINE`.
    3. **Deploy 0.4.0.**
  - **MySQL and MariaDB:** test the upgrade on a copy of the table first, and run it during a quiet period.
