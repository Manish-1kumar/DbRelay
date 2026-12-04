using Microsoft.EntityFrameworkCore;

namespace EfCore.Sample;

/// <summary>
/// The application's own EF Core model. The outbox table is not part of it: DbRelay creates and owns that table, and EF Core
/// does not need to know about it.
/// </summary>
internal sealed class ShopDbContext(DbContextOptions<ShopDbContext> options) : DbContext(options)
{
    /// <summary>The schema of the sample's orders table and of the outbox table. A constant, not user input.</summary>
    public const string Schema = "efcore_sample";

    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema(Schema);
        modelBuilder.Entity<Order>(order =>
        {
            order.ToTable("orders");
            order.Property(o => o.Id).HasColumnName("id");
            order.Property(o => o.Customer).HasColumnName("customer");
            order.Property(o => o.Total).HasColumnName("total").HasPrecision(12, 2);
        });
    }
}

/// <summary>An order, written by EF Core.</summary>
internal sealed class Order
{
    public Guid Id { get; set; }

    public required string Customer { get; set; }

    public decimal Total { get; set; }
}
