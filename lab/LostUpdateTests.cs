using System.ComponentModel.DataAnnotations;
using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// Twenty message handlers each reserve one unit of the same product at the same moment, the way a burst of
// OrderPlaced messages processed in parallel does. A barrier makes them all read before any of them writes,
// so the overlap is guaranteed instead of left to timing.
public sealed class LostUpdateTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Handlers = 20;
    const int StartQuantity = 100;
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    [Fact]
    public async Task Without_a_concurrency_token_read_modify_write_loses_updates()
    {
        var id = await SeedAsync(s => s.PlainStock);
        using var barrier = new Barrier(Handlers);

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
            var stock = await db.PlainStock.SingleAsync(s => s.Id == id);
            barrier.SignalAndWait();                       // everyone has read 100
            stock.Quantity -= 1;
            await db.SaveChangesAsync();                   // every save succeeds
        })));

        var final = await QuantityAsync(s => s.PlainStock, id);
        output.WriteLine($"no token: {Handlers} reservations, quantity {StartQuantity} -> {final}, {final - (StartQuantity - Handlers)} lost");
        Assert.Equal(StartQuantity - 1, final);            // 19 of 20 reservations vanished, no exception anywhere
    }

    [Fact]
    public async Task With_xmin_as_concurrency_token_conflicts_throw_and_a_retry_applies_every_update()
    {
        var id = await SeedAsync(s => s.VersionedStock);
        using var barrier = new Barrier(Handlers);
        var conflicts = 0;

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            var first = true;
            while (true)
            {
                await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
                var stock = await db.VersionedStock.SingleAsync(s => s.Id == id);
                if (first) { barrier.SignalAndWait(); first = false; }
                stock.Quantity -= 1;
                try
                {
                    await db.SaveChangesAsync();
                    return;
                }
                catch (DbUpdateConcurrencyException)
                {
                    Interlocked.Increment(ref conflicts);  // someone else changed the row since we read it: read again
                }
            }
        })));

        var final = await QuantityAsync(s => s.VersionedStock, id);
        output.WriteLine($"xmin token + retry: quantity {StartQuantity} -> {final}, {conflicts} conflicts retried");
        Assert.Equal(StartQuantity - Handlers, final);
        Assert.True(conflicts >= Handlers - 1);            // at least everyone but the first writer had to retry once
    }

    [Fact]
    public async Task An_atomic_update_needs_neither_a_token_nor_a_retry()
    {
        var id = await SeedAsync(s => s.PlainStock);
        using var barrier = new Barrier(Handlers);

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
            barrier.SignalAndWait();
            var updated = await db.PlainStock
                .Where(s => s.Id == id && s.Quantity > 0)  // the business rule goes in the WHERE clause
                .ExecuteUpdateAsync(u => u.SetProperty(s => s.Quantity, s => s.Quantity - 1));
            Assert.Equal(1, updated);
        })));

        var final = await QuantityAsync(s => s.PlainStock, id);
        output.WriteLine($"atomic update: quantity {StartQuantity} -> {final}");
        Assert.Equal(StartQuantity - Handlers, final);
    }

    async Task<int> SeedAsync<T>(Func<ShopDb, DbSet<T>> set) where T : class, IStock, new()
    {
        await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
        var stock = new T { Quantity = StartQuantity };
        set(db).Add(stock);
        await db.SaveChangesAsync();
        return stock.Id;
    }

    async Task<int> QuantityAsync<T>(Func<ShopDb, DbSet<T>> set, int id) where T : class, IStock
    {
        await using var db = new ShopDb((_postgres.GetConnectionString() + ";Timeout=5"));
        return (await set(db).AsNoTracking().SingleAsync(s => s.Id == id)).Quantity;
    }
}

public interface IStock
{
    int Id { get; }
    int Quantity { get; set; }
}

public sealed class PlainStock : IStock
{
    public int Id { get; set; }
    public int Quantity { get; set; }
}

public sealed class VersionedStock : IStock
{
    public int Id { get; set; }
    public int Quantity { get; set; }

    [Timestamp]
    public uint Version { get; set; } // mapped to PostgreSQL's xmin system column by Npgsql
}

public sealed class ShopDb(string connectionString) : DbContext
{
    public DbSet<PlainStock> PlainStock => Set<PlainStock>();
    public DbSet<VersionedStock> VersionedStock => Set<VersionedStock>();

    protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseNpgsql(connectionString);
}
