using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using System.Data.Common;

public class Customer { public long Id { get; set; } public string Email { get; set; } = ""; public string Name { get; set; } = ""; }
public class Product { public long Id { get; set; } public string Name { get; set; } = ""; public int Stock { get; set; } public uint Version { get; set; } }
public class Order { public long Id { get; set; } public long CustomerId { get; set; } public string Status { get; set; } = ""; public long TotalCents { get; set; } public DateTime CreatedAt { get; set; } public List<OrderLine> Lines { get; set; } = []; }
public class OrderLine { public long Id { get; set; } public long OrderId { get; set; } public long ProductId { get; set; } public int Quantity { get; set; } }
public class CouponUse { public long Id { get; set; } public long CustomerId { get; set; } public string Code { get; set; } = ""; }

public class LoyaltyAccount { public long Id { get; set; } public int Points { get; set; } }

public class LabDb(DbContextOptions options) : DbContext(options)
{
    public DbSet<Customer> Customers => Set<Customer>();
    public DbSet<Product> Products => Set<Product>();
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OrderLine> OrderLines => Set<OrderLine>();
    public DbSet<CouponUse> CouponUses => Set<CouponUse>();
    public DbSet<LoyaltyAccount> LoyaltyAccounts => Set<LoyaltyAccount>();
    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Customer>().ToTable("customers"); b.Entity<Product>().ToTable("products").Ignore(p => p.Version);
        b.Entity<Order>().ToTable("orders"); b.Entity<OrderLine>().ToTable("order_lines"); b.Entity<CouponUse>().ToTable("coupon_uses"); b.Entity<LoyaltyAccount>().ToTable("loyalty_accounts");
        foreach (var e in b.Model.GetEntityTypes()) foreach (var p in e.GetProperties())
            p.SetColumnName(string.Concat(p.Name.Select((c, i) => char.IsUpper(c) ? (i > 0 ? "_" : "") + char.ToLower(c) : c.ToString())));
    }
}
// the same model with xmin as the concurrency token
public class LabDbWithToken(DbContextOptions options) : LabDb(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);
        modelBuilder.Entity<Product>().Property(p => p.Version).IsRowVersion();
    }
}
public class Counter : DbCommandInterceptor
{
    public int Count; public string Last = "";
    public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand c, CommandEventData d, InterceptionResult<DbDataReader> r, CancellationToken t = default)
    { Interlocked.Increment(ref Count); Last = c.CommandText; return new(r); }
}
