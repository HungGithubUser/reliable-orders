// generated from the edited pages by gen.js
using System.Data;using Microsoft.EntityFrameworkCore;using Npgsql;
static class S{
public static async Task A(IDbContextFactory<Db> factory,Msg message,CancellationToken ct){
await using var outer = await factory.CreateDbContextAsync(ct);
var strategy = outer.Database.CreateExecutionStrategy();
await strategy.ExecuteAsync(async ct =>
{
    await using var db = await factory.CreateDbContextAsync(ct);   // a new, empty change tracker on every attempt
    await using var tx = await db.Database.BeginTransactionAsync(ct);
    if (await db.Orders.AnyAsync(o => o.Id == message.OrderId, ct))
        return;                                                    // an earlier attempt or delivery already committed
    // load, decide, change: everything, because a retry starts again from here
    db.Orders.Add(new Order { Id = message.OrderId, Customer = message.Customer });
    await db.SaveChangesAsync(ct);                                 // 23505 here: the order may already be saved, see below
    await tx.CommitAsync(ct);
}, ct);   // without this token, a wait between retries (up to 30 s) ignores a shutdown
}
public static async Task B(IDbContextFactory<Db> factory,Msg message,CancellationToken ct){
await using var outer = await factory.CreateDbContextAsync(ct);
var strategy = outer.Database.CreateExecutionStrategy();
await strategy.ExecuteAsync(async ct =>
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
}, ct);   // without this token, a wait between retries (up to 30 s) ignores a shutdown
}
public static async Task<ReservationResult> C(IDbContextFactory<Db> factory,int id,Guid messageId,CancellationToken ct){
await using var outer = await factory.CreateDbContextAsync(ct);
return await outer.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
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
}, ct);   // without this token, a wait between retries (up to 30 s) ignores a shutdown
}
public static async Task D(Db db,Guid paymentId,CancellationToken ct){
await db.Database.CreateExecutionStrategy().ExecuteInTransactionAsync(
    ct => db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct),
    ct => db.Payments.AsNoTracking().AnyAsync(p => p.Id == paymentId, ct),
    ct);   // your own token: without it, nothing here can be cancelled
db.ChangeTracker.AcceptAllChanges();
}
public static async Task E(string cs,int id,Guid messageId,CancellationToken ct){
await using var outer = new StockDb(cs, retry: true);
var strategy = outer.Database.CreateExecutionStrategy();
await strategy.ExecuteAsync(async ct =>
{
    await using var db = new StockDb(cs, retry: true);       // a new context per attempt
    await using var tx = await db.Database.BeginTransactionAsync(IsolationLevel.RepeatableRead, ct);
    if (await db.Processed.AnyAsync(p => p.MessageId == messageId, ct)) return; // an earlier attempt or delivery committed
    db.Processed.Add(new ProcessedMessage { MessageId = messageId });       // saved together with the stock
    var stock = await db.Stock.SingleAsync(s => s.Id == id, ct); // read again on every attempt
    if (stock.Quantity <= 0) throw new OutOfStockException();
    stock.Quantity -= 1;
    await db.SaveChangesAsync(ct);
    await tx.CommitAsync(ct);
}, ct);
}
public static async Task PageLoop(NpgsqlDataSource db){
while (true)
{
    await using var conn = await db.OpenConnectionAsync();
    await using var tx = await conn.BeginTransactionAsync();

    await using var pick = new NpgsqlCommand(
        "select id from jobs where not done order by id limit 1 for update skip locked", conn, tx);
    var id = await pick.ExecuteScalarAsync();
    if (id is null) return;          // the test stops here; a real worker waits and asks again

    await Jobs.Run(db, (int)id);          // the job itself, inside the transaction

    await using var mark = new NpgsqlCommand("update jobs set done = true where id = @id", conn, tx);
    mark.Parameters.AddWithValue("id", id);
    await mark.ExecuteNonQueryAsync();
    await tx.CommitAsync();
}
}}
