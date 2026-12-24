# Using DbRelay with EF Core

DbRelay does not depend on EF Core, and it doesn't need to. It writes the outbox message with **the connection and
transaction you give it**, and it never opens, commits, rolls back or disposes them. EF Core exposes both, so EF Core,
Dapper and DbRelay can share one connection and one transaction. One commit then stores your EF Core changes, your Dapper
writes and the outbox message together; a rollback stores none of them.

Both ways of sharing are tested on every database DbRelay supports (see [Databases](#databases)). For a runnable ASP.NET Core
app, see [`samples/EfCore.Sample`](https://github.com/Manish-1kumar/DbRelay/blob/main/samples/EfCore.Sample/Program.cs).

## Registration

Register EF Core as usual, and DbRelay on the same data source. The outbox table is not part of your EF Core model.
From [`samples/EfCore.Sample/Program.cs`](https://github.com/Manish-1kumar/DbRelay/blob/main/samples/EfCore.Sample/Program.cs) (abridged):

```csharp
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

builder.Services.AddDbContext<ShopDbContext>((sp, options) => options.UseNpgsql(sp.GetRequiredService<NpgsqlDataSource>()));

builder.Services.AddDbRelay(relay =>
{
    relay.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>(), pg => pg.Schema = ShopDbContext.Schema);
    relay.UseDeliveryHandler<LoggingDeliveryHandler>();
});
```

Create the outbox table once with `IOutboxSchemaManager.EnsureCreatedAsync()`, or run `GetCreateScript()` through your
migration process. Your own tables still come from your EF Core migrations.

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

## Databases

The code above is the same on every database; only the two registration calls change. Use the same connection string for
EF Core and DbRelay.

| Database | EF Core provider | DbRelay package | Tests |
|---|---|---|---|
| PostgreSQL | `Npgsql.EntityFrameworkCore.PostgreSQL` (EF Core 10) | `DbRelay.PostgreSql` | [`EntityFrameworkCoreTests.cs`](https://github.com/Manish-1kumar/DbRelay/blob/main/tests/DbRelay.IntegrationTests/EntityFrameworkCoreTests.cs) |
| SQL Server | `Microsoft.EntityFrameworkCore.SqlServer` (EF Core 10) | `DbRelay.SqlServer` | [`SqlServerEntityFrameworkCoreTests.cs`](https://github.com/Manish-1kumar/DbRelay/blob/main/tests/DbRelay.SqlServer.Tests/SqlServerEntityFrameworkCoreTests.cs), with a retrying execution strategy |
| Oracle | `Oracle.EntityFrameworkCore` (EF Core 10) | `DbRelay.Oracle` | [`OracleEntityFrameworkCoreTests.cs`](https://github.com/Manish-1kumar/DbRelay/blob/main/tests/DbRelay.Oracle.Tests/OracleEntityFrameworkCoreTests.cs) |
| MySQL, MariaDB | `Pomelo.EntityFrameworkCore.MySql` (EF Core 9) | `DbRelay.MySql` or `DbRelay.MariaDb` | [`MySqlEntityFrameworkCoreTests.cs`](https://github.com/Manish-1kumar/DbRelay/blob/main/tests/DbRelay.MySql.Tests/MySqlEntityFrameworkCoreTests.cs) |

```csharp
// In AddDbContext (EF Core), then in AddDbRelay (DbRelay):

// PostgreSQL
options.UseNpgsql(dataSource);
relay.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>());

// SQL Server
options.UseSqlServer(connectionString);
relay.UseSqlServer(connectionString);

// Oracle
options.UseOracle(connectionString);
relay.UseOracle(connectionString);

// MySQL or MariaDB (Pomelo). To pass Pomelo a connection you open yourself, put
// "AllowUserVariables=True;UseAffectedRows=False" in its connection string (see below).
options.UseMySql(connectionString, ServerVersion.AutoDetect(connectionString));
relay.UseMySql(connectionString); // or relay.UseMariaDb(connectionString)
```

- **MySQL and MariaDB: use Pomelo.** It is built on MySqlConnector, the driver DbRelay uses. Oracle's
  `MySql.EntityFrameworkCore` is built on MySql.Data, whose connection DbRelay rejects. Pomelo's latest release supports
  EF Core 9, which runs on .NET 8 and later.
  - **Pomelo requires `AllowUserVariables=True;UseAffectedRows=False`** in the connection string. It adds them itself when it
    opens the connection, so the "EF Core starts the transaction" way needs nothing extra.
  - When you pass Pomelo a connection you have already opened, it cannot change that connection's string. Pomelo then throws
    `InvalidOperationException`, so add both settings to your connection string yourself.
  - DbRelay works with both settings. Use the same connection string for `UseMySql`. The MySQL tests run DbRelay's enqueue
    and its dispatcher with them.
- **SQL Server:** EF Core 10 asks for Microsoft.Data.SqlClient 6.1 or later. `DbRelay.SqlServer` brings 7.1.2, so your app
  runs 7.1.2, and so do the tests.
- The tests run in CI against every database version in the matrix: PostgreSQL 15 to 18, SQL Server 2019, 2022 and 2025,
  Oracle 23ai and 21c XE, MySQL 8.0, 8.4 and 9, and MariaDB 10.11, 11.4 and 11.8.

## Things to know

- **Call `SaveChangesAsync` before you commit.** DbRelay writes its row when you call `EnqueueAsync`. It never calls
  `SaveChanges`, so EF Core changes that are still only tracked are not part of the commit.
- **Retrying execution strategies (`EnableRetryOnFailure`).**
  - EF Core refuses a transaction you begin yourself while a retrying strategy is configured: the first `SaveChanges` throws
    `InvalidOperationException`.
  - Run the whole unit of work inside the strategy, and save with `acceptAllChangesOnSuccess: false`:

    ```csharp
    db.Orders.Add(order);

    var strategy = db.Database.CreateExecutionStrategy();
    await strategy.ExecuteAsync(async () =>
    {
        await using var efTransaction = await db.Database.BeginTransactionAsync(ct);
        await db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct); // the changes stay pending for a retry
        await outbox.EnqueueAsync(efTransaction.GetDbTransaction(), new OrderPlaced(order.Id), ct);
        await efTransaction.CommitAsync(ct);
    });

    db.ChangeTracker.AcceptAllChanges();
    ```

  - **Don't use plain `SaveChangesAsync()` inside the strategy.** After a failed attempt, EF Core treats the order as saved
    and doesn't insert it again, but the retry enqueues the message again. The message then commits without its order. The
    SQL Server test fails this way when the flag is removed.
  - A retried attempt enqueues a new message with a new ID. The failed attempt's message rolled back with it, so exactly
    one message is stored.
  - A failure during the commit itself is ambiguous: the attempt may have committed. EF Core's guidance on
    [commit failures](https://learn.microsoft.com/ef/core/miscellaneous/connection-resiliency#transaction-commit-failure-and-the-idempotency-issue)
    applies.
- **The connection must be the provider's own connection type** (`NpgsqlConnection`, `SqlConnection`, `OracleConnection` or
  MySqlConnector's `MySqlConnection`). EF Core gives you the real one. A profiling wrapper, such as MiniProfiler's
  `ProfiledDbConnection`, is rejected (known issue K10). Pass the inner connection and transaction.
- **Ambient `TransactionScope`** is not covered here. Use an explicit transaction, as above.
