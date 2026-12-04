using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using Dapper;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MySqlConnector;

namespace DbRelay.MySql.Tests;

/// <summary>
/// EF Core (Pomelo.EntityFrameworkCore.MySql, EF Core 9), Dapper and DbRelay sharing one MySqlConnector
/// <see cref="MySqlConnection"/> and one transaction (docs/efcore.md), in both directions, on MySQL and MariaDB. Pomelo is the EF
/// Core provider built on MySqlConnector, the driver DbRelay.MySql uses.
/// </summary>
public sealed class MySqlEntityFrameworkCoreTests(MySqlFixture fixture) : IAsyncLifetime
{
    private readonly List<(ServiceProvider Services, string Schema)> _created = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var (services, schema) in _created)
        {
            await services.DisposeAsync();
            await MySqlTestHelpers.DropSchemaAsync(fixture, schema);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EF_Core_joins_the_application_transaction_that_Dapper_and_DbRelay_use(bool commit)
    {
        RequireDatabase();
        var (outbox, admin, connectionString) = await CreateAsync();

        string orderId;
        Guid messageId;
        await using (var connection = new MySqlConnection(connectionString))
        {
            await connection.OpenAsync(Ct);
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            await using var db = new OrdersContext(new DbContextOptionsBuilder<OrdersContext>()
                .UseMySql(connection, ServerVersion.AutoDetect(connection)).Options);
            await db.Database.UseTransactionAsync(transaction, Ct);

            (orderId, messageId) = await WriteAllThreeAsync(db, connection, transaction, outbox);

            if (commit)
            {
                await transaction.CommitAsync(Ct);
            }
            else
            {
                await transaction.RollbackAsync(Ct);
            }

            Assert.Equal(ConnectionState.Open, connection.State); // DbRelay left the caller's connection alone
        }

        await AssertAllOrNothingAsync(admin, connectionString, orderId, messageId, commit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Dapper_and_DbRelay_join_a_transaction_that_EF_Core_started(bool commit)
    {
        RequireDatabase();
        var (outbox, admin, connectionString) = await CreateAsync();

        string orderId;
        Guid messageId;
        await using (var db = new OrdersContext(new DbContextOptionsBuilder<OrdersContext>()
            .UseMySql(connectionString, ServerVersion.AutoDetect(connectionString)).Options))
        {
            await using var efTransaction = await db.Database.BeginTransactionAsync(Ct);

            (orderId, messageId) = await WriteAllThreeAsync(db, db.Database.GetDbConnection(), efTransaction.GetDbTransaction(), outbox);

            if (commit)
            {
                await efTransaction.CommitAsync(Ct);
            }
            else
            {
                await efTransaction.RollbackAsync(Ct);
            }
        }

        await AssertAllOrNothingAsync(admin, connectionString, orderId, messageId, commit);
    }

    [Fact]
    public async Task With_the_settings_Pomelo_requires_the_dispatcher_delivers_a_message_EF_Core_committed()
    {
        RequireDatabase();
        var (outbox, _, connectionString) = await CreateAsync();

        // The application's own open connection, joined by Pomelo: the case that needs the settings in the connection string.
        Guid messageId;
        await using (var connection = new MySqlConnection(connectionString))
        {
            await connection.OpenAsync(Ct);
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            await using var db = new OrdersContext(new DbContextOptionsBuilder<OrdersContext>()
                .UseMySql(connection, ServerVersion.AutoDetect(connection)).Options);
            await db.Database.UseTransactionAsync(transaction, Ct);
            (_, messageId) = await WriteAllThreeAsync(db, connection, transaction, outbox);
            await transaction.CommitAsync(Ct);
        }

        // DbRelay's dispatcher, on the same connection string, claims, delivers and acknowledges the message.
        var delivered = new ConcurrentDictionary<Guid, int>();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true, Args = [] });
        builder.Services.AddDbRelay(relay =>
        {
            relay.UseMySql(connectionString);
            relay.UseDeliveryHandler((message, ct) =>
            {
                delivered.AddOrUpdate(message.Id, 1, (_, n) => n + 1);
                return Task.FromResult(DeliveryResult.Delivered());
            });
            relay.ConfigureDispatcher(d => d.PollingInterval = TimeSpan.FromMilliseconds(50));
            relay.ConfigureMaintenance(m =>
            {
                m.CleanupEnabled = false;
                m.StatisticsInterval = null;
            });
        });

        using var host = builder.Build();
        var admin = host.Services.GetRequiredService<IOutboxAdmin>();
        await host.StartAsync(Ct);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while ((await admin.GetAsync(messageId, Ct))?.Status != OutboxMessageStatus.Delivered && DateTime.UtcNow < deadline)
        {
            await Task.Delay(100, Ct);
        }

        await host.StopAsync(Ct);

        Assert.Equal(OutboxMessageStatus.Delivered, (await admin.GetAsync(messageId, Ct))?.Status);
        Assert.True(delivered.ContainsKey(messageId), "the handler never received the message");
    }

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    /// <summary>
    /// A schema (in MySQL, a database) with the outbox, created by DbRelay, and the two business tables the tests write to. Every
    /// connection, DbRelay's included, uses that database and the same connection string, so no table name is qualified.
    /// </summary>
    /// <remarks>
    /// Pomelo requires <c>AllowUserVariables=True;UseAffectedRows=False</c>. It adds them to a connection string it is given, but
    /// it cannot change the string of a connection that is already open, so an application that passes its own open connection
    /// must include them (docs/efcore.md). DbRelay works with both settings, here on its own connections too.
    /// </remarks>
    private async Task<(IOutbox Outbox, IOutboxAdmin Admin, string ConnectionString)> CreateAsync()
    {
        var schema = MySqlTestHelpers.NewSchemaName();
        await MySqlTestHelpers.CreateSchemaAsync(fixture, schema);
        var connectionString = new MySqlConnectionStringBuilder(fixture.ConnectionString)
        {
            Database = schema,
            AllowUserVariables = true,
            UseAffectedRows = false,
        }.ConnectionString;

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseMySql(connectionString);
            relay.DisableDispatcher();
        });
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        _created.Add((provider, schema));

        await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        await using var connection = new MySqlConnection(connectionString);
        await connection.OpenAsync(Ct);
        await connection.ExecuteAsync("CREATE TABLE orders (id varchar(32) NOT NULL PRIMARY KEY, note varchar(200) NOT NULL)");
        await connection.ExecuteAsync("CREATE TABLE order_notes (order_id varchar(32) NOT NULL, note varchar(200) NOT NULL)");
        return (provider.GetRequiredService<IOutbox>(), provider.GetRequiredService<IOutboxAdmin>(), connectionString);
    }

    /// <summary>An EF Core insert, a Dapper insert and an outbox message, all on one connection and transaction.</summary>
    private static async Task<(string OrderId, Guid MessageId)> WriteAllThreeAsync(
        OrdersContext db, DbConnection connection, DbTransaction transaction, IOutbox outbox)
    {
        var orderId = Guid.NewGuid().ToString("N");
        db.Orders.Add(new Order { Id = orderId, Note = "ef" });
        await db.SaveChangesAsync(Ct); // EF Core writes before the commit; DbRelay never calls SaveChanges

        await connection.ExecuteAsync("INSERT INTO order_notes (order_id, note) VALUES (@orderId, 'dapper')", new { orderId }, transaction);
        var messageId = await outbox.EnqueueAsync(transaction, new OrderPlaced(orderId), Ct);
        return (orderId, messageId);
    }

    private static async Task AssertAllOrNothingAsync(IOutboxAdmin admin, string connectionString, string orderId, Guid messageId, bool committed)
    {
        await using var check = new MySqlConnection(connectionString);
        await check.OpenAsync(Ct);
        var orders = await check.ExecuteScalarAsync<long>("SELECT COUNT(*) FROM orders WHERE id = @orderId", new { orderId });
        var notes = await check.ExecuteScalarAsync<long>("SELECT COUNT(*) FROM order_notes WHERE order_id = @orderId", new { orderId });
        var message = await admin.GetAsync(messageId, Ct);

        var expected = committed ? 1L : 0L;
        Assert.Equal(expected, orders);
        Assert.Equal(expected, notes);
        Assert.Equal(committed, message is not null);
    }

    private sealed record OrderPlaced(string OrderId);

    private sealed class Order
    {
        public required string Id { get; set; }

        public required string Note { get; set; }
    }

    private sealed class OrdersContext(DbContextOptions<OrdersContext> options) : DbContext(options)
    {
        public DbSet<Order> Orders => Set<Order>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.Entity<Order>(e =>
            {
                e.ToTable("orders");
                e.Property(o => o.Id).HasColumnName("id").HasMaxLength(32);
                e.Property(o => o.Note).HasColumnName("note").HasMaxLength(200);
            });
    }
}
