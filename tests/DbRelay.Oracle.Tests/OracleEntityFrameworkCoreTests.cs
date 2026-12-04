using System.Data;
using System.Data.Common;
using Dapper;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Oracle.ManagedDataAccess.Client;

namespace DbRelay.Oracle.Tests;

/// <summary>
/// EF Core (Oracle.EntityFrameworkCore 10), Dapper and DbRelay sharing one <see cref="OracleConnection"/> and one transaction
/// (docs/efcore.md), in both directions. Compiled for net10.0 and later only, because Oracle's EF Core 10 provider requires .NET 10.
/// </summary>
public sealed class OracleEntityFrameworkCoreTests(OracleFixture fixture) : IAsyncLifetime
{
    private readonly List<(ServiceProvider Services, string Schema)> _created = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var (services, schema) in _created)
        {
            await services.DisposeAsync();
            await OracleTestHelpers.DropSchemaAsync(fixture, schema);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EF_Core_joins_the_application_transaction_that_Dapper_and_DbRelay_use(bool commit)
    {
        RequireDatabase();
        var (outbox, admin, schema) = await CreateAsync();

        string orderId;
        Guid messageId;
        await using (var connection = await fixture.OpenAsync())
        {
            await using var transaction = (OracleTransaction)await connection.BeginTransactionAsync(Ct);
            await using var db = new OrdersContext(Options(b => b.UseOracle(connection)), schema);
            await db.Database.UseTransactionAsync(transaction, Ct);

            (orderId, messageId) = await WriteAllThreeAsync(db, connection, transaction, outbox, schema);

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

        await AssertAllOrNothingAsync(admin, schema, orderId, messageId, commit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Dapper_and_DbRelay_join_a_transaction_that_EF_Core_started(bool commit)
    {
        RequireDatabase();
        var (outbox, admin, schema) = await CreateAsync();

        string orderId;
        Guid messageId;
        await using (var db = new OrdersContext(Options(b => b.UseOracle(fixture.ConnectionString)), schema))
        {
            await using var efTransaction = await db.Database.BeginTransactionAsync(Ct);

            (orderId, messageId) = await WriteAllThreeAsync(db, db.Database.GetDbConnection(), efTransaction.GetDbTransaction(), outbox, schema);

            if (commit)
            {
                await efTransaction.CommitAsync(Ct);
            }
            else
            {
                await efTransaction.RollbackAsync(Ct);
            }
        }

        await AssertAllOrNothingAsync(admin, schema, orderId, messageId, commit);
    }

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    /// <summary>
    /// A schema (in Oracle, a user) with the outbox, created by DbRelay, and the two business tables the tests write to. DbRelay
    /// stores configured names in upper case, and so do these tables.
    /// </summary>
    private async Task<(IOutbox Outbox, IOutboxAdmin Admin, string Schema)> CreateAsync()
    {
        var schema = OracleTestHelpers.NewSchemaName();
        await OracleTestHelpers.CreateSchemaAsync(fixture, schema);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseOracle(fixture.ConnectionString, o => o.Schema = schema);
            relay.DisableDispatcher();
        });
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        _created.Add((provider, schema));

        await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        await using var connection = await fixture.OpenAsync();
        var owner = OracleTestHelpers.Quote(schema);
        await connection.ExecuteAsync($"CREATE TABLE {owner}.\"ORDERS\" (\"ID\" NVARCHAR2(32) NOT NULL PRIMARY KEY, \"NOTE\" NVARCHAR2(200) NOT NULL)");
        await connection.ExecuteAsync($"CREATE TABLE {owner}.\"ORDER_NOTES\" (\"ORDER_ID\" NVARCHAR2(32) NOT NULL, \"NOTE\" NVARCHAR2(200) NOT NULL)");
        return (provider.GetRequiredService<IOutbox>(), provider.GetRequiredService<IOutboxAdmin>(), schema);
    }

    /// <summary>The schema is part of the model, so each schema gets its own cached model.</summary>
    private static DbContextOptions<OrdersContext> Options(Action<DbContextOptionsBuilder<OrdersContext>> provider)
    {
        var builder = new DbContextOptionsBuilder<OrdersContext>();
        provider(builder);
        builder.ReplaceService<IModelCacheKeyFactory, SchemaModelCacheKeyFactory>();
        return builder.Options;
    }

    /// <summary>An EF Core insert, a Dapper insert and an outbox message, all on one connection and transaction.</summary>
    private static async Task<(string OrderId, Guid MessageId)> WriteAllThreeAsync(
        OrdersContext db, DbConnection connection, DbTransaction transaction, IOutbox outbox, string schema)
    {
        var orderId = Guid.NewGuid().ToString("N");
        db.Orders.Add(new Order { Id = orderId, Note = "ef" });
        await db.SaveChangesAsync(Ct); // EF Core writes before the commit; DbRelay never calls SaveChanges

        await connection.ExecuteAsync(
            $"INSERT INTO {OracleTestHelpers.Quote(schema)}.\"ORDER_NOTES\" (\"ORDER_ID\", \"NOTE\") VALUES (:orderId, N'dapper')",
            new { orderId },
            transaction);
        var messageId = await outbox.EnqueueAsync(transaction, new OrderPlaced(orderId), Ct);
        return (orderId, messageId);
    }

    private async Task AssertAllOrNothingAsync(IOutboxAdmin admin, string schema, string orderId, Guid messageId, bool committed)
    {
        await using var check = await fixture.OpenAsync();
        var owner = OracleTestHelpers.Quote(schema);
        var orders = await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {owner}.\"ORDERS\" WHERE \"ID\" = :orderId", new { orderId });
        var notes = await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {owner}.\"ORDER_NOTES\" WHERE \"ORDER_ID\" = :orderId", new { orderId });
        var message = await admin.GetAsync(messageId, Ct);

        var expected = committed ? 1 : 0;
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

    private sealed class SchemaModelCacheKeyFactory : IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) => (context.GetType(), ((OrdersContext)context).SchemaName, designTime);
    }

    private sealed class OrdersContext(DbContextOptions<OrdersContext> options, string schemaName) : DbContext(options)
    {
        public string SchemaName { get; } = schemaName;

        public DbSet<Order> Orders => Set<Order>();

        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.Entity<Order>(e =>
            {
                e.ToTable("ORDERS", SchemaName.ToUpperInvariant());
                e.Property(o => o.Id).HasColumnName("ID").HasMaxLength(32);
                e.Property(o => o.Note).HasColumnName("NOTE").HasMaxLength(200);
            });
    }
}
