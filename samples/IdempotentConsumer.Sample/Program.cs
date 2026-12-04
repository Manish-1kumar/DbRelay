using Dapper;
using DbRelay;
using IdempotentConsumer.Sample;
using Npgsql;

// Enqueues three orders, delivers them to an idempotent consumer (InvoiceHandler), simulates one lost acknowledgement, and
// prints the result: four deliveries, three invoices. The receiver tables live in the same database here only to keep the
// sample small; in a real system they belong to the receiving service's own database.

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Outbox")
    ?? throw new InvalidOperationException("Set the connection string 'ConnectionStrings:Outbox'.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<LostAcknowledgement>();
builder.Services.AddDbRelay(relay =>
{
    relay.UsePostgreSql(sp => sp.GetRequiredService<NpgsqlDataSource>(), pg => pg.Schema = "idempotent_sample");
    relay.UseDeliveryHandler<InvoiceHandler>();
    relay.ConfigureDispatcher(d => d.PollingInterval = TimeSpan.FromMilliseconds(200));
    relay.ConfigureRetry(r => r.InitialDelay = TimeSpan.FromSeconds(1));
});

using var host = builder.Build();
var dataSource = host.Services.GetRequiredService<NpgsqlDataSource>();

await host.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync();
await using (var connection = await dataSource.OpenConnectionAsync())
{
    await connection.ExecuteAsync(
        """
        CREATE SCHEMA IF NOT EXISTS receiver;
        CREATE TABLE IF NOT EXISTS receiver.processed_messages (message_id uuid PRIMARY KEY, processed_at timestamptz NOT NULL DEFAULT now());
        CREATE TABLE IF NOT EXISTS receiver.invoices (order_id uuid PRIMARY KEY, customer text NOT NULL, total numeric(12, 2) NOT NULL);
        """);
}

await host.StartAsync();

var outbox = host.Services.GetRequiredService<IOutbox>();
var orders = new[] { new OrderPlaced(Guid.NewGuid(), "Ada", 42.50m), new OrderPlaced(Guid.NewGuid(), "Grace", 18.00m), new OrderPlaced(Guid.NewGuid(), "Linus", 7.25m) };
var ids = new List<Guid>();
foreach (var order in orders)
{
    ids.Add(await outbox.EnqueueStandaloneAsync(order));
}

var admin = host.Services.GetRequiredService<IOutboxAdmin>();
var deadline = DateTime.UtcNow.AddSeconds(30);
while (DateTime.UtcNow < deadline)
{
    var states = await Task.WhenAll(ids.Select(id => admin.GetAsync(id)));
    if (states.All(s => s?.Status == OutboxMessageStatus.Delivered))
    {
        break;
    }

    await Task.Delay(200);
}

await host.StopAsync();

await using (var connection = await dataSource.OpenConnectionAsync())
{
    var invoiced = await connection.ExecuteScalarAsync<long>(
        "SELECT count(*) FROM receiver.invoices WHERE order_id = ANY(@orderIds)", new { orderIds = orders.Select(o => o.OrderId).ToArray() });
    var attempts = (await Task.WhenAll(ids.Select(id => admin.GetAsync(id)))).Sum(m => m?.AttemptCount ?? 0);
    Console.WriteLine($"Orders: {orders.Length}. Deliveries: {attempts}. Invoices: {invoiced}.");
}
