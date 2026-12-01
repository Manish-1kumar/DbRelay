using Dapper;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace DbRelay.IntegrationTests;

/// <summary>
/// EF Core, Dapper and DbRelay sharing one <see cref="NpgsqlConnection"/> and one transaction (docs/efcore.md), in both
/// directions: the application owns the transaction and EF Core joins it, or EF Core owns it and Dapper and DbRelay join it.
/// Compiled for net10.0 and later only, because EF Core 10 requires .NET 10.
/// </summary>
public sealed class EntityFrameworkCoreTests(PostgreSqlFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EF_Core_joins_the_application_transaction_that_Dapper_and_DbRelay_use(bool commit)
    {
        await using var schema = await CreateSchemaAsync();
        await using var producer = schema.CreateProducer();
        var outbox = producer.GetRequiredService<IOutbox>();

        Guid orderId;
        Guid messageId;
        await using (var connection = await fixture.DataSource.OpenConnectionAsync(Ct))
        {
            await using var transaction = await connection.BeginTransactionAsync(Ct);
            await using var db = new OrdersContext(Options(b => b.UseNpgsql(connection)), schema.Name);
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

            Assert.Equal(System.Data.ConnectionState.Open, connection.State); // DbRelay left the caller's connection alone
        }

        await AssertAllOrNothingAsync(schema, orderId, messageId, commit);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Dapper_and_DbRelay_join_a_transaction_that_EF_Core_started(bool commit)
    {
        await using var schema = await CreateSchemaAsync();
        await using var producer = schema.CreateProducer();
        var outbox = producer.GetRequiredService<IOutbox>();

        Guid orderId;
        Guid messageId;
        await using (var db = new OrdersContext(Options(b => b.UseNpgsql(fixture.DataSource)), schema.Name))
        {
            await using var efTransaction = await db.Database.BeginTransactionAsync(Ct);
            var connection = db.Database.GetDbConnection();
            var transaction = efTransaction.GetDbTransaction();

            (orderId, messageId) = await WriteAllThreeAsync(db, connection, transaction, outbox, schema);

            if (commit)
            {
                await efTransaction.CommitAsync(Ct);
            }
            else
            {
                await efTransaction.RollbackAsync(Ct);
            }
        }

        await AssertAllOrNothingAsync(schema, orderId, messageId, commit);
    }

    private async Task<TestSchema> CreateSchemaAsync()
    {
        var schema = await TestSchema.CreateAsync(fixture);
        await using var connection = await fixture.DataSource.OpenConnectionAsync(Ct);
        await connection.ExecuteAsync($"CREATE TABLE \"{schema.Name}\".order_notes (order_id uuid NOT NULL, note text NOT NULL)");
        return schema;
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
    private static async Task<(Guid OrderId, Guid MessageId)> WriteAllThreeAsync(
        OrdersContext db, System.Data.Common.DbConnection connection, System.Data.Common.DbTransaction transaction, IOutbox outbox, TestSchema schema)
    {
        var orderId = Guid.NewGuid();
        db.Orders.Add(new Order { Id = orderId, Sequence = 1, Note = "ef" });
        await db.SaveChangesAsync(Ct); // EF Core writes before the commit; DbRelay never calls SaveChanges

        await connection.ExecuteAsync(
            $"INSERT INTO \"{schema.Name}\".order_notes (order_id, note) VALUES (@orderId, 'dapper')", new { orderId }, transaction);
        var messageId = await outbox.EnqueueAsync(transaction, new OrderPlaced(orderId, 1, "ef"), Ct);
        return (orderId, messageId);
    }

    private async Task AssertAllOrNothingAsync(TestSchema schema, Guid orderId, Guid messageId, bool committed)
    {
        await using var check = await fixture.DataSource.OpenConnectionAsync(Ct);
        var orders = await check.ExecuteScalarAsync<long>($"SELECT count(*) FROM {schema.Orders} WHERE id = @orderId", new { orderId });
        var notes = await check.ExecuteScalarAsync<long>($"SELECT count(*) FROM \"{schema.Name}\".order_notes WHERE order_id = @orderId", new { orderId });
        var row = await schema.GetRowAsync(messageId);
        var expected = committed ? 1L : 0L;
        Assert.Equal(expected, orders);
        Assert.Equal(expected, notes);
        Assert.Equal(committed, row is not null);
    }

    private sealed class Order
    {
        public Guid Id { get; set; }

        public int Sequence { get; set; }

        public string Note { get; set; } = string.Empty;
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
                e.Property(o => o.Id).HasColumnName("id");
                e.Property(o => o.Sequence).HasColumnName("sequence");
                e.Property(o => o.Note).HasColumnName("note");
            });
    }
}
