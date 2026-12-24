using System.ComponentModel.DataAnnotations;
using System.Data;
using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using Xunit;

// >>> printed: ef-core-lost 2
public class Stock
{
    public int Id { get; set; }
    public int Quantity { get; set; }

    [Timestamp]
    public uint Version { get; set; } // mapped to PostgreSQL's xmin system column
}
// <<<
public enum ReservationResult { Reserved, OutOfStock, AlreadyDone }
public class OutOfStockException : Exception;
public class Order { public Guid Id { get; set; } public string Customer { get; set; } = ""; }
public class OutboxMessage { public int Id { get; set; } public Guid OrderId { get; set; } public string Type { get; set; } = ""; }
public class Payment { public Guid Id { get; set; } public decimal Amount { get; set; } }
public class ProcessedMessage { [Key] public Guid MessageId { get; set; } }
public record PlaceOrder(Guid OrderId, string Customer);
public class ShopDb(DbContextOptions<ShopDb> o) : DbContext(o)
{
    public DbSet<Stock> Stock => Set<Stock>(); public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>(); public DbSet<Payment> Payments => Set<Payment>();
}
public class StockDb(string cs, bool retry) : DbContext
{
    public DbSet<Stock> Stock => Set<Stock>(); public DbSet<ProcessedMessage> Processed => Set<ProcessedMessage>();
    protected override void OnConfiguring(DbContextOptionsBuilder o) => o.UseNpgsql(cs, n => { if (retry) n.EnableRetryOnFailure(); });
}
class Factory(string cs) : IDbContextFactory<ShopDb>
{
    public ShopDb CreateDbContext() => new(new DbContextOptionsBuilder<ShopDb>().UseNpgsql(cs, n => n.EnableRetryOnFailure()).Options);
}

class Printed(IDbContextFactory<ShopDb> factory, string cs)
{
    const string ConsumerName = "shipping";
    public async Task<ReservationResult> ReserveWithToken(int id, CancellationToken ct)
    {
// >>> printed: ef-core-lost 3
for (var attempt = 1; ; attempt++)
{
    await using var db = await factory.CreateDbContextAsync(ct);   // a new context reads the row again
    var stock = await db.Stock.SingleAsync(s => s.Id == id, ct);
    if (stock.Quantity == 0)
        return ReservationResult.OutOfStock;                       // decide again, on the new value
    stock.Quantity -= 1;
    try
    {
        await db.SaveChangesAsync(ct);
        return ReservationResult.Reserved;
    }
    catch (DbUpdateConcurrencyException) when (attempt < 10)
    {
        await Task.Delay(Random.Shared.Next(10, 50) * attempt, ct);
    }
}
// <<<
    }
    public async Task<ReservationResult> ReserveOnce(Guid messageId, int id, CancellationToken ct)
    {
// >>> printed: ef-core-lost 6
await using var outer = await factory.CreateDbContextAsync(ct);
return await outer.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
{
    await using var db = await factory.CreateDbContextAsync(ct);
    await using var tx = await db.Database.BeginTransactionAsync(ct);

    var isNew = await db.Database.ExecuteSqlAsync(
        $"insert into processed_messages (message_id) values ({messageId}) on conflict do nothing", ct);
    if (isNew == 0)
        return ReservationResult.AlreadyDone;    // already reserved: continue as for Reserved

    var updated = await db.Stock
        .Where(s => s.Id == id && s.Quantity > 0)
        .ExecuteUpdateAsync(u => u.SetProperty(s => s.Quantity, s => s.Quantity - 1), ct);
    if (updated == 0)
        return ReservationResult.OutOfStock;     // id rolled back: a redelivery decides again

    await tx.CommitAsync(ct);
    return ReservationResult.Reserved;
});
// <<<
    }
    public async Task Place(PlaceOrder message, CancellationToken ct)
    {
// >>> printed: ef-core-retry-strategy 6
await using var outer = await factory.CreateDbContextAsync(ct);
var strategy = outer.Database.CreateExecutionStrategy();
await strategy.ExecuteAsync(async () =>
{
    await using var db = await factory.CreateDbContextAsync(ct);   // a new, empty change tracker on every attempt
    await using var tx = await db.Database.BeginTransactionAsync(ct);
    if (await db.Orders.AnyAsync(o => o.Id == message.OrderId, ct))
        return;                                                    // an earlier attempt or delivery already committed
    db.Orders.Add(new Order { Id = message.OrderId, Customer = message.Customer });
    await db.SaveChangesAsync(ct);
    db.Outbox.Add(new OutboxMessage { OrderId = message.OrderId, Type = "OrderPlaced" });
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
});
// <<<
    }
    public async Task RepeatableRead(Guid messageId, int id)
    {
// >>> printed: ef-core-serial 4
await using var outer = new StockDb(cs, retry: true);
var strategy = outer.Database.CreateExecutionStrategy();
await strategy.ExecuteAsync(async () =>
{
    await using var db = new StockDb(cs, retry: true);       // a new context per attempt
    await using var tx = await db.Database.BeginTransactionAsync(IsolationLevel.RepeatableRead);
    if (await db.Processed.AnyAsync(p => p.MessageId == messageId)) return; // an earlier attempt or delivery committed
    db.Processed.Add(new ProcessedMessage { MessageId = messageId });       // saved together with the stock
    var stock = await db.Stock.SingleAsync(s => s.Id == id); // read again on every attempt
    if (stock.Quantity <= 0) throw new OutOfStockException();
    stock.Quantity -= 1;
    await db.SaveChangesAsync();
    await tx.CommitAsync();
});
// <<<
    }
    public async Task Pay(ShopDb db, Guid paymentId)
    {
// >>> printed: ef-core-retry-on 4
await db.Database.CreateExecutionStrategy().ExecuteInTransactionAsync(
    ct => db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct),
    ct => db.Payments.AsNoTracking().AnyAsync(p => p.Id == paymentId, ct));
db.ChangeTracker.AcceptAllChanges();
// <<<
    }
    public async Task<bool> Claim(ShopDb db, Guid messageId, CancellationToken ct)
    {
// >>> printed: idempotent 7
await using var tx = await db.Database.BeginTransactionAsync(ct);

var claimed = await db.Database.ExecuteSqlAsync(
    $"insert into processed_messages (consumer, message_id) values ({ConsumerName}, {messageId}) on conflict do nothing", ct);
if (claimed == 0) return false;   // already processed

// change your entities here; ExecuteUpdateAsync is also covered by this transaction
await db.SaveChangesAsync(ct);
await tx.CommitAsync(ct);
return true;
// <<<
    }
}

public class EfRuns
{
    [Fact]
    public async Task Each_block_runs_and_a_repeat_changes_nothing()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await pg.StartAsync();
        var cs = pg.GetConnectionString(); var f = new Factory(cs); var p = new Printed(f, cs);
        await using (var a = f.CreateDbContext())
        {
            await a.Database.EnsureCreatedAsync();
            await a.Database.ExecuteSqlRawAsync("""create table "Processed" ("MessageId" uuid primary key); create table processed_messages (consumer text not null default '', message_id uuid not null, primary key (consumer, message_id))""");
            a.Stock.Add(new Stock { Id = 1, Quantity = 100 }); await a.SaveChangesAsync();
        }
        async Task<int> Qty() { await using var d = f.CreateDbContext(); return (await d.Stock.SingleAsync()).Quantity; }

        var r = await Task.WhenAll(Enumerable.Range(0, 5).Select(_ => p.ReserveWithToken(1, default)));
        Assert.All(r, x => Assert.Equal(ReservationResult.Reserved, x)); Assert.Equal(95, await Qty());

        var m = Guid.NewGuid();
        Assert.Equal(ReservationResult.Reserved, await p.ReserveOnce(m, 1, default));
        Assert.Equal(ReservationResult.AlreadyDone, await p.ReserveOnce(m, 1, default)); Assert.Equal(94, await Qty());

        var o = new PlaceOrder(Guid.NewGuid(), "c"); await p.Place(o, default); await p.Place(o, default);
        await using (var d = f.CreateDbContext()) Assert.Equal((1, 1), (await d.Orders.CountAsync(), await d.Outbox.CountAsync()));

        m = Guid.NewGuid(); await p.RepeatableRead(m, 1); await p.RepeatableRead(m, 1); Assert.Equal(93, await Qty());

        await using (var d = f.CreateDbContext()) { var id = Guid.NewGuid(); d.Payments.Add(new Payment { Id = id, Amount = 1 }); await p.Pay(d, id); }
        await using (var d = f.CreateDbContext()) Assert.Equal(1, await d.Payments.CountAsync());

        // the context of this block: without EnableRetryOnFailure
        ShopDb Plain() => new(new DbContextOptionsBuilder<ShopDb>().UseNpgsql(cs).Options);
        m = Guid.NewGuid();
        await using (var d = Plain()) Assert.True(await p.Claim(d, m, default));
        await using (var d = Plain()) Assert.False(await p.Claim(d, m, default));
    }
}
