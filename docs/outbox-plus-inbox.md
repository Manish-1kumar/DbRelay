# Outbox plus inbox in one transaction

DbRelay delivers at least once, so a consumer can receive the same message more than once
([reliability.md](reliability.md)). An **idempotent consumer** records each message ID in the same transaction as its
effect, behind a unique key. Then the effect and its record commit together or not at all.

This guide shows the full pattern: a consumer **claims the message key with OnceGuard**, writes its business data, and
**enqueues the next message with DbRelay**, all in one database transaction:

```text
claim key (OnceGuard)  ->  write business row  ->  enqueue next message (DbRelay)  ->  commit
```

If the transaction commits, the key, the business data and the next message all exist. If it rolls back, none of them
exists, so a redelivery is processed normally.

- DbRelay sends reliably. OnceGuard receives safely. Neither library depends on the other.
- OnceGuard 0.1 is implemented and tested but **not on nuget.org yet**. The code here uses its 0.1 API.
- The hand-rolled version of the same idea is in [`samples/IdempotentConsumer.Sample`](https://github.com/Manish-1kumar/DbRelay/tree/main/samples/IdempotentConsumer.Sample).
  Use it when you do not want the OnceGuard package, or when your database is one of the three DbRelay databases that
  OnceGuard does not support yet.

## When to use it

Use this pattern when:

- a consumer changes data in its own database in response to a message, and the message can arrive more than once;
- the consumer also produces a follow-up message through DbRelay.

Do not use it for side effects outside your database, such as a payment API call. OnceGuard's leased mode covers that
case, together with the downstream system's own idempotency key.

## 1. Install the packages

```shell
dotnet add package DbRelay.PostgreSql --version 0.4.1
dotnet add package Leonix.OnceGuard.PostgreSql   # after the first release
```

For SQL Server, use `DbRelay.SqlServer` and `Leonix.OnceGuard.SqlServer`. Use the provider for the database that holds
the consumer's business tables. That database holds the outbox table and the OnceGuard table too.

## 2. Register both libraries on one data source

```csharp
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddDbRelay(relay =>
{
    relay.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>(), pg => pg.Schema = "app");
    relay.UseDeliveryHandler<FulfillmentHandler>();
});

builder.Services.AddOnceGuard(guard =>
{
    guard.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>(), pg => pg.Schema = "app");
    guard.Options.DefaultRetention = TimeSpan.FromDays(7);
});
```

At startup, create both schemas. Both calls are explicit and idempotent:

```csharp
await app.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(ct);
await app.Services.GetRequiredService<IOnceGuardSchemaManager>().EnsureCreatedAsync(ct);
```

## 3. Claim, write and enqueue in one transaction

DbRelay opens no transaction while a handler runs. The handler opens its own connection and transaction, as it would
for any idempotent consumer. The claim must be the **first statement** in that transaction.

```csharp
using Dapper;
using DbRelay;
using Leonix.OnceGuard;
using Npgsql;

internal sealed class FulfillmentHandler(
    NpgsqlDataSource dataSource,
    IOnceGuard guard,
    IOutbox outbox,
    IMessageSerializer serializer,
    ILogger<FulfillmentHandler> logger) : IMessageDeliveryHandler
{
    public async Task<DeliveryResult> DeliverAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        var order = serializer.Deserialize<OrderPlaced>(message.Payload.Span);

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The scope names the unit of work. The value is DbRelay's message ID, which is the same on every attempt.
        var claim = await guard.TryClaimAsync(
            transaction,
            new IdempotencyKey("orders.fulfillment", message.Id.ToString("N")),
            cancellationToken);

        if (claim.Status == ClaimStatus.Duplicate)
        {
            // A live claim already exists: this message was handled before. Nothing to write.
            await transaction.RollbackAsync(cancellationToken);
            logger.LogInformation("Message {MessageId}: duplicate delivery, nothing to do", message.Id);
            return DeliveryResult.Delivered();
        }

        if (claim.Status == ClaimStatus.FingerprintMismatch)
        {
            // A claim exists for the same key with a different payload fingerprint. Do not process it.
            await transaction.RollbackAsync(cancellationToken);
            return DeliveryResult.DeadLetter("The message key was already claimed with a different payload.");
        }

        await connection.ExecuteAsync(
            "INSERT INTO app.shipments (order_id, customer) VALUES (@OrderId, @Customer)",
            order,
            transaction);

        // The next message joins the same transaction as the claim and the shipment.
        await outbox.EnqueueAsync(transaction, new OrderFulfilled(order.OrderId), cancellationToken);

        // The claim, the shipment and the next message commit together, or none of them does.
        await transaction.CommitAsync(cancellationToken);
        return DeliveryResult.Delivered();
    }
}
```

Why this is safe:

- **Duplicate, already committed.** The claim returns `Duplicate`. The handler writes nothing and returns `Delivered`.
- **Duplicate, at the same time.** The second claim waits on the key's unique index until the first transaction ends. If
  the first commits, the second gets `Duplicate`. If the first rolls back, the second gets `Claimed` and does the work.
- **Crash before commit, or commit error.** The database rolls back the claim with the other writes. DbRelay retries the
  message, and the retry claims the key again.
- **Lost acknowledgement.** The work committed, but DbRelay did not record success. DbRelay delivers again, the claim
  returns `Duplicate`, and the effect is not applied twice. The next message was committed once with the first attempt.

Return `Delivered` only **after** the commit succeeds. If the commit throws, let the exception reach DbRelay: it counts
as a transient failure and the message is retried.

## 4. Choose the key and the retention

- **Scope:** a fixed name for the unit of work, such as the message type (`orders.fulfillment`). It must be 1 to 100
  characters.
- **Value:** `OutboxMessage.Id.ToString("N")`, or another stable ID from your broker. It must be 1 to 200 characters.
  Keys compare exactly and case-sensitively on every database.
- **Fingerprint (optional):** pass `ClaimOptions.Fingerprint` (for example, a SHA-256 hash of the payload, at most 64
  bytes). Then a reused key with a different payload returns `FingerprintMismatch` instead of `Duplicate`. Use it when
  key collision or key reuse is possible.
- **Retention:** OnceGuard remembers a key for `DefaultRetention` (7 days by default, set per call with
  `ClaimOptions.Retention`). That window is the deduplication window. Make it longer than the longest time in which a
  duplicate can arrive, including dead-letter requeues and manual redelivery.

To delete expired keys on a schedule, register the optional cleanup service:

```csharp
builder.Services.AddOnceGuardCleanup(o => o.Interval = TimeSpan.FromMinutes(10));
```

## 5. More than two services

The next service repeats the same pattern with its own database:

1. Receives `OrderFulfilled` (from DbRelay, a broker or a webhook).
2. Claims `new IdempotencyKey("orders.notification", messageId)` in its own transaction.
3. Writes its data and enqueues its next message in that transaction.
4. Commits, then acknowledges the delivery.

Each service owns its key table and its outbox table. Keep the key scope stable and distinct per consumer, so that two
different consumers never share a key by accident.

## Without OnceGuard

If you do not want the package, use your own processed-message table with the message ID as its primary key, in the
same transaction. [`samples/IdempotentConsumer.Sample`](https://github.com/Manish-1kumar/DbRelay/tree/main/samples/IdempotentConsumer.Sample) shows this. OnceGuard
adds concurrent-duplicate waiting, a fingerprint check, expiry and cleanup.
