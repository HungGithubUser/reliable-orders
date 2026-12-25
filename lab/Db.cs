using Microsoft.EntityFrameworkCore;
using Testcontainers.MsSql;

namespace Proofs;

public class Account
{
    public int Id { get; set; }
    public decimal Balance { get; set; }
    public byte[] RowVersion { get; set; } = [];
    public List<Voucher> Vouchers { get; set; } = [];
}

public class Voucher
{
    public int Id { get; set; }
    public int AccountId { get; set; }
    public decimal Remaining { get; set; }
}

public class Spend
{
    public int Id { get; set; }
    public int AccountId { get; set; }
    public decimal Amount { get; set; }
}

public class RequestKey
{
    public int Id { get; set; }
    public string Key { get; set; } = "";
}

public class OutboxRow
{
    public int Id { get; set; }
    public string Payload { get; set; } = "";
    public DateTime? ProcessedAt { get; set; }
    public DateTime? DeadLetteredAt { get; set; }
    public int RetryCount { get; set; }
}

public class ShopDb(string connectionString, bool versionedVoucher = false, int commandTimeout = 30) : DbContext
{
    public bool VersionedVoucher => versionedVoucher;
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<Voucher> Vouchers => Set<Voucher>();
    public DbSet<Spend> Spends => Set<Spend>();
    public DbSet<RequestKey> RequestKeys => Set<RequestKey>();
    public DbSet<OutboxRow> Outbox => Set<OutboxRow>();

    protected override void OnConfiguring(DbContextOptionsBuilder o) => o
        .UseSqlServer(connectionString, s => s.CommandTimeout(commandTimeout))
        .ReplaceService<Microsoft.EntityFrameworkCore.Infrastructure.IModelCacheKeyFactory, PerVariant>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<Account>().Property(x => x.RowVersion).IsRowVersion();
        b.Entity<Account>().Property(x => x.Balance).HasPrecision(18, 0);
        b.Entity<Spend>().Property(x => x.Amount).HasPrecision(18, 0);
        b.Entity<RequestKey>().HasIndex(x => x.Key).IsUnique();
        var remaining = b.Entity<Voucher>().Property(x => x.Remaining).HasPrecision(18, 0);
        if (versionedVoucher) remaining.IsConcurrencyToken(); // the fix: UPDATE ... WHERE Remaining = <value read>
    }

    sealed class PerVariant : Microsoft.EntityFrameworkCore.Infrastructure.IModelCacheKeyFactory
    {
        public object Create(DbContext context, bool designTime) => (typeof(ShopDb), ((ShopDb)context).VersionedVoucher, designTime);
    }
}

public sealed class SqlFixture : IAsyncLifetime
{
    readonly MsSqlContainer _sql = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
    int _n;

    public Task InitializeAsync() => _sql.StartAsync();
    public Task DisposeAsync() => _sql.DisposeAsync().AsTask();

    // Every test gets its own empty database.
    public async Task<string> NewDatabaseAsync()
    {
        var cs = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(_sql.GetConnectionString())
        { InitialCatalog = $"shop{Interlocked.Increment(ref _n)}" }.ConnectionString;
        await using var db = new ShopDb(cs);
        await db.Database.EnsureCreatedAsync();
        return cs;
    }
}

[CollectionDefinition("sql")]
public class SqlCollection : ICollectionFixture<SqlFixture>;
