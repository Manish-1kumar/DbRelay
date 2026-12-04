using DbRelay;
using EfCore.Sample;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

// EF Core writes the order and DbRelay writes the outbox message in the same transaction, so they commit together or not
// at all. DbRelay does not depend on EF Core: it only needs the transaction EF Core is using (docs/efcore.md).

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Outbox")
    ?? throw new InvalidOperationException("Set the connection string 'ConnectionStrings:Outbox'.");

// snippet: efcore-registration
// One NpgsqlDataSource for EF Core and for DbRelay. The DI container owns it; neither of them disposes it.
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));

// EF Core as usual. With EnableRetryOnFailure, run each transaction inside db.Database.CreateExecutionStrategy() instead
// (see docs/efcore.md).
builder.Services.AddDbContext<ShopDbContext>((sp, options) => options.UseNpgsql(sp.GetRequiredService<NpgsqlDataSource>()));

builder.Services.AddDbRelay(relay =>
{
    relay.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>(), pg => pg.Schema = ShopDbContext.Schema);
    relay.UseDeliveryHandler<LoggingDeliveryHandler>();
    relay.ConfigureDispatcher(d => d.PollingInterval = TimeSpan.FromMilliseconds(500));
});
// end-snippet

var app = builder.Build();

// The outbox schema and table, created idempotently. If the application's database user may not run DDL, run
// IOutboxSchemaManager.GetCreateScript() through your migration process instead.
await app.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync();

// The sample's orders table. A real application creates it with EF Core migrations; plain SQL keeps the sample small.
// (Database.EnsureCreated() would do nothing here: it skips any database that already has tables, such as the outbox.)
await using (var scope = app.Services.CreateAsyncScope())
{
    await scope.ServiceProvider.GetRequiredService<ShopDbContext>().Database.ExecuteSqlRawAsync(
        "CREATE TABLE IF NOT EXISTS efcore_sample.orders (id uuid PRIMARY KEY, customer text NOT NULL, total numeric(12, 2) NOT NULL)");
}

// snippet: efcore-enqueue
app.MapPost("/orders", async (PlaceOrderRequest request, ShopDbContext db, IOutbox outbox, CancellationToken ct) =>
{
    var order = new Order { Id = Guid.NewGuid(), Customer = request.Customer, Total = request.Total };

    // EF Core begins the transaction on its connection. DbRelay writes the outbox row on that same connection, inside this
    // transaction, and never commits, rolls back or disposes either of them.
    await using var transaction = await db.Database.BeginTransactionAsync(ct);

    db.Orders.Add(order);
    await db.SaveChangesAsync(ct); // before the commit: DbRelay never calls SaveChanges

    var messageId = await outbox.EnqueueAsync(
        transaction.GetDbTransaction(), new OrderPlaced(order.Id, order.Customer, order.Total), ct);

    // The order and the message commit together, or neither does. If this line is never reached,
    // disposing the transaction rolls both back and nothing is delivered.
    await transaction.CommitAsync(ct);

    return Results.Created($"/orders/{order.Id}", new { orderId = order.Id, messageId });
});
// end-snippet

app.MapGet("/orders/{id:guid}", async (Guid id, ShopDbContext db, CancellationToken ct) =>
    await db.Orders.AsNoTracking().SingleOrDefaultAsync(o => o.Id == id, ct) is { } order
        ? Results.Ok(new { order.Id, order.Customer, order.Total })
        : Results.NotFound());

app.MapGet("/outbox/messages/{id:guid}", async (Guid id, IOutboxAdmin admin, CancellationToken ct) =>
    await admin.GetAsync(id, ct) is { } message
        ? Results.Ok(new
        {
            message.Id,
            message.MessageType,
            Status = message.Status.ToString(),
            message.AttemptCount,
            message.CreatedAt,
            message.DeliveredAt,
            message.LastError,
        })
        : Results.NotFound());

app.Run();
