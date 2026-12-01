# Using DbRelay with EF Core

DbRelay does not depend on EF Core, and it doesn't need to. It writes the outbox message with **the connection and
transaction you give it**, and it never opens, commits, rolls back or disposes them. EF Core exposes both, so EF Core,
Dapper and DbRelay can share one connection and one transaction. One commit then stores your EF Core changes, your Dapper
writes and the outbox message together; a rollback stores none of them.

Both ways of sharing are tested on PostgreSQL with EF Core 10 (`tests/DbRelay.IntegrationTests/EntityFrameworkCoreTests.cs`).

## EF Core starts the transaction

```csharp
await using var efTransaction = await db.Database.BeginTransactionAsync(ct);
var connection = db.Database.GetDbConnection();     // the NpgsqlConnection EF Core opened
var transaction = efTransaction.GetDbTransaction(); // the NpgsqlTransaction behind it

db.Orders.Add(order);
await db.SaveChangesAsync(ct);                       // EF Core writes inside the transaction

await connection.ExecuteAsync("INSERT INTO order_notes ...", note, transaction);      // Dapper
await outbox.EnqueueAsync(transaction, new OrderPlaced(order.Id), ct);                 // DbRelay

await efTransaction.CommitAsync(ct);                 // all three commit together
```

## You own the connection and transaction

```csharp
await using var connection = await dataSource.OpenConnectionAsync(ct);
await using var transaction = await connection.BeginTransactionAsync(ct);

await using var db = new OrdersContext(new DbContextOptionsBuilder<OrdersContext>().UseNpgsql(connection).Options);
await db.Database.UseTransactionAsync(transaction, ct); // EF Core joins your transaction

db.Orders.Add(order);
await db.SaveChangesAsync(ct);
await connection.ExecuteAsync("INSERT INTO order_notes ...", note, transaction);
await outbox.EnqueueAsync(transaction, new OrderPlaced(order.Id), ct);

await transaction.CommitAsync(ct);
```

## Things to know

- **Call `SaveChangesAsync` before you commit.** DbRelay writes its row when you call `EnqueueAsync`. It never calls
  `SaveChanges`, so EF Core changes that are still only tracked are not part of the commit.
- **Retrying execution strategies (`EnableRetryOnFailure`).**
  - EF Core refuses a transaction you start yourself while a retrying strategy is configured.
  - Run the whole unit of work inside the strategy, so a retry repeats every write, including the enqueue:

    ```csharp
    var strategy = db.Database.CreateExecutionStrategy();
    await strategy.ExecuteAsync(async () =>
    {
        await using var efTransaction = await db.Database.BeginTransactionAsync(ct);
        // ... SaveChanges, Dapper and EnqueueAsync, as above ...
        await efTransaction.CommitAsync(ct);
    });
    ```

  - A retried attempt enqueues a new message with a new ID. The failed attempt rolled back, so nothing is duplicated.
- **The connection must be the provider's own connection type** (`NpgsqlConnection`, `SqlConnection`, `OracleConnection` or
  `MySqlConnection`). EF Core gives you the real one. A profiling wrapper, such as MiniProfiler's `ProfiledDbConnection`, is
  rejected (known issue K10). Pass the inner connection and transaction.
- **Other providers work the same way:** SQL Server, Oracle and MySQL/MariaDB with their EF Core providers. Only PostgreSQL is
  covered by the EF Core tests today.
- **Ambient `TransactionScope`** is not covered here. Use an explicit transaction, as above.
