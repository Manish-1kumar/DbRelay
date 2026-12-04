using System.Data;
using System.Data.Common;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace DbRelay.SqlServer.Tests;

/// <summary>
/// EF Core (Microsoft.EntityFrameworkCore.SqlServer 10), Dapper and DbRelay sharing one <see cref="SqlConnection"/> and one
/// transaction (docs/efcore.md): in both directions, and inside a retrying execution strategy. Compiled for net10.0 and later
/// only, because EF Core 10 requires .NET 10.
/// </summary>
public sealed class SqlServerEntityFrameworkCoreTests(SqlServerFixture fixture) : IAsyncLifetime
{
    private readonly List<(ServiceProvider Services, string Schema)> _created = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var (services, schema) in _created)
        {
            await services.DisposeAsync();
            await using var connection = new SqlConnection(fixture.ConnectionString);
            await connection.OpenAsync();
            await TestDatabase.DropSchemaAsync(connection, schema);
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
        await using (var connection = new SqlConnection(fixture.ConnectionString))
        {
            await connection.OpenAsync(Ct);
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(Ct);
            await using var db = new OrdersContext(Options(b => b.UseSqlServer(connection)), schema);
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
        await using (var db = new OrdersContext(Options(b => b.UseSqlServer(fixture.ConnectionString)), schema))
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

    [Fact]
    public async Task A_retrying_execution_strategy_refuses_a_transaction_begun_outside_it()
    {
        RequireDatabase();
        var (_, _, schema) = await CreateAsync();
        await using var db = new OrdersContext(Options(b => b.UseSqlServer(fixture.ConnectionString, sql => sql.EnableRetryOnFailure())), schema);

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var outside = await db.Database.BeginTransactionAsync(Ct);
            db.Orders.Add(new Order { Id = NewOrderId(), Note = "outside" });
            await db.SaveChangesAsync(Ct);
        });

        Assert.Contains("CreateExecutionStrategy", refused.Message, StringComparison.Ordinal);
        await using var check = new SqlConnection(fixture.ConnectionString);
        Assert.Equal(0, await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM [{schema}].[orders]"));
    }

    [Fact]
    public async Task Inside_a_retrying_execution_strategy_a_retried_attempt_stores_the_order_and_one_message()
    {
        RequireDatabase();
        var (outbox, admin, schema) = await CreateAsync();
        const int SimulatedTransientError = 51002; // raised with THROW below; the strategy is told to treat it as transient
        var options = Options(b => b.UseSqlServer(
            fixture.ConnectionString,
            sql => sql.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(100), errorNumbersToAdd: [SimulatedTransientError])));

        // The pattern in docs/efcore.md: the entity is added once, SaveChanges keeps its changes for a retry, and the whole unit of
        // work (EF Core, Dapper and the enqueue) runs inside the strategy.
        var orderId = NewOrderId();
        var messageIds = new List<Guid>();
        await using (var db = new OrdersContext(options, schema))
        {
            db.Orders.Add(new Order { Id = orderId, Note = "ef" });
            await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
            {
                await using var transaction = await db.Database.BeginTransactionAsync(Ct);
                await db.SaveChangesAsync(acceptAllChangesOnSuccess: false, Ct);

                var dbTransaction = transaction.GetDbTransaction();
                var connection = db.Database.GetDbConnection();
                await connection.ExecuteAsync(
                    $"INSERT INTO [{schema}].[order_notes] ([order_id], [note]) VALUES (@orderId, N'dapper')", new { orderId }, dbTransaction);
                messageIds.Add(await outbox.EnqueueAsync(dbTransaction, new OrderPlaced(orderId), Ct));

                if (messageIds.Count == 1)
                {
                    // The first attempt fails after every write, before the commit.
                    await connection.ExecuteAsync($"THROW {SimulatedTransientError}, N'simulated transient failure', 1;", transaction: dbTransaction);
                }

                await transaction.CommitAsync(Ct);
            });
            db.ChangeTracker.AcceptAllChanges();
        }

        Assert.Equal(2, messageIds.Count); // two attempts, each enqueued once
        await AssertAllOrNothingAsync(admin, schema, orderId, messageIds[1], committed: true);
        Assert.Null(await admin.GetAsync(messageIds[0], Ct)); // the failed attempt's message rolled back with its order
        await using var check = new SqlConnection(fixture.ConnectionString);
        Assert.Equal(1, await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM [{schema}].[outbox_messages]"));
    }

    private void RequireDatabase() => Assert.SkipWhen(fixture.SkipReason is not null, fixture.SkipReason ?? string.Empty);

    private static string NewOrderId() => Guid.NewGuid().ToString("N");

    /// <summary>A schema with the outbox (created by DbRelay) and the two business tables the tests write to.</summary>
    private async Task<(IOutbox Outbox, IOutboxAdmin Admin, string Schema)> CreateAsync()
    {
        var schema = DbRelay.Testing.TestSchemaNames.New("p");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbRelay(relay =>
        {
            relay.UseSqlServer(fixture.ConnectionString!, o => o.Schema = schema);
            relay.DisableDispatcher();
        });
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        _created.Add((provider, schema));

        await provider.GetRequiredService<IOutboxSchemaManager>().EnsureCreatedAsync(Ct);
        await using var connection = new SqlConnection(fixture.ConnectionString);
        await connection.OpenAsync(Ct);
        await connection.ExecuteAsync(
            $"""
            CREATE TABLE [{schema}].[orders] ([id] nvarchar(32) NOT NULL PRIMARY KEY, [note] nvarchar(200) NOT NULL);
            CREATE TABLE [{schema}].[order_notes] ([order_id] nvarchar(32) NOT NULL, [note] nvarchar(200) NOT NULL);
            """);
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
        var orderId = NewOrderId();
        db.Orders.Add(new Order { Id = orderId, Note = "ef" });
        await db.SaveChangesAsync(Ct); // EF Core writes before the commit; DbRelay never calls SaveChanges

        await connection.ExecuteAsync(
            $"INSERT INTO [{schema}].[order_notes] ([order_id], [note]) VALUES (@orderId, N'dapper')", new { orderId }, transaction);
        var messageId = await outbox.EnqueueAsync(transaction, new OrderPlaced(orderId), Ct);
        return (orderId, messageId);
    }

    private async Task AssertAllOrNothingAsync(IOutboxAdmin admin, string schema, string orderId, Guid messageId, bool committed)
    {
        await using var check = new SqlConnection(fixture.ConnectionString);
        await check.OpenAsync(Ct);
        var orders = await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM [{schema}].[orders] WHERE [id] = @orderId", new { orderId });
        var notes = await check.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM [{schema}].[order_notes] WHERE [order_id] = @orderId", new { orderId });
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
                e.ToTable("orders", SchemaName);
                e.Property(o => o.Id).HasColumnName("id").HasMaxLength(32);
                e.Property(o => o.Note).HasColumnName("note").HasMaxLength(200);
            });
    }
}
