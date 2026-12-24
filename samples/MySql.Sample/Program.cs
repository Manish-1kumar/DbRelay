using Dapper;
using DbRelay;
using MySql.Sample;
using MySqlConnector;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Outbox")
    ?? throw new InvalidOperationException("Set the connection string 'ConnectionStrings:Outbox'.");

// snippet: mysql-registration
builder.Services.AddDbRelay(relay =>
{
    // In MySQL a schema is a database. With no Schema set, DbRelay uses the connection's database (Database=...), which
    // holds both the orders table and the outbox table. DbRelay never creates databases. UseMariaDb from the DbRelay.MariaDb
    // package registers the same provider for MariaDB.
    relay.UseMySql(connectionString);

    // This worker enqueues and delivers. In an application that should only enqueue (for example a web API whose messages
    // are delivered by a separate worker), remove UseDeliveryHandler and call DisableDispatcher instead:
    // relay.DisableDispatcher();
    relay.UseDeliveryHandler<ConsoleDeliveryHandler>();

    relay.ConfigureDispatcher(dispatcher =>
    {
        dispatcher.PollingInterval = TimeSpan.FromMilliseconds(500);
        dispatcher.DeliveryTimeout = TimeSpan.FromSeconds(20);
        dispatcher.LeaseDuration = TimeSpan.FromMinutes(1); // must be at least twice DeliveryTimeout
    });

    relay.ConfigureRetry(retry =>
    {
        retry.MaxAttempts = 8;                        // including the first attempt; then the message is dead-lettered
        retry.InitialDelay = TimeSpan.FromSeconds(2); // delay before the first retry
        retry.BackoffMultiplier = 3;                  // 2 s, 6 s, 18 s, ... before jitter
        retry.MaxDelay = TimeSpan.FromMinutes(10);    // cap for computed delays and for handler-supplied RetryAfter
        retry.IsPermanentFailure = exception => exception is FormatException or NotSupportedException;
    });
});
// end-snippet

builder.Services.AddHostedService<OrderProducer>();

using var host = builder.Build();

// Explicit, idempotent schema creation, then the sample's business table. The database in the connection string must exist.
await host.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync();
await using (var connection = new MySqlConnection(connectionString))
{
    await connection.OpenAsync();
    await connection.ExecuteAsync(
        """
        CREATE TABLE IF NOT EXISTS orders (
            id CHAR(36) NOT NULL PRIMARY KEY,
            customer VARCHAR(200) NOT NULL,
            total DECIMAL(12, 2) NOT NULL);
        """);
}

await host.RunAsync();
