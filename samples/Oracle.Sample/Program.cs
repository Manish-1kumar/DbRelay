using Dapper;
using DbRelay;
using Oracle.ManagedDataAccess.Client;
using Oracle.Sample;

var builder = Host.CreateApplicationBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Outbox")
    ?? throw new InvalidOperationException("Set the connection string 'ConnectionStrings:Outbox'.");

// snippet: oracle-registration
builder.Services.AddDbRelay(relay =>
{
    // Oracle has no separate schema objects: a schema is a user. With no Schema set, DbRelay uses the connection's
    // user, which owns both the orders table and the outbox table. UseOracle never creates users.
    relay.UseOracle(connectionString);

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

// Explicit, idempotent schema creation, then the sample's business table. Oracle commits DDL implicitly, so DbRelay runs
// its schema script on its own connection, never on a transaction.
await host.Services.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync();
await using (var connection = new OracleConnection(connectionString))
{
    await connection.OpenAsync();
    var exists = await connection.ExecuteScalarAsync<int>("SELECT COUNT(*) FROM user_tables WHERE table_name = 'ORDERS'");
    if (exists == 0)
    {
        await connection.ExecuteAsync(
            "CREATE TABLE orders (id RAW(16) NOT NULL PRIMARY KEY, customer NVARCHAR2(200) NOT NULL, total NUMBER(12, 2) NOT NULL)");
    }
}

await host.RunAsync();
