using Microsoft.EntityFrameworkCore;
using Npgsql;

public record OrderRow(long Id, DateTime CreatedAt, int LineCount);
public interface IProvider { Task Charge(); }
public class SlowProvider(int ms) : IProvider { public Task Charge() => Task.Delay(ms); }

public static class Before
{
    public static async Task<bool> Reserve(LabDb db, long id)
    {
        var product = await db.Products.SingleAsync(p => p.Id == id);
        if (product.Stock < 1) return false;
        product.Stock -= 1;
        await db.SaveChangesAsync();
        return true;
    }
    public static async Task<bool> UseCoupon(LabDb db, long customerId, string code)
    {
        if (await db.CouponUses.AnyAsync(c => c.CustomerId == customerId && c.Code == code)) return false;
        db.CouponUses.Add(new CouponUse { CustomerId = customerId, Code = code });
        await db.SaveChangesAsync();
        return true;
    }
    public static async Task Pay(LabDb db, long orderId, IProvider provider)
    {
        await using var tx = await db.Database.BeginTransactionAsync();
        var order = await db.Orders.SingleAsync(o => o.Id == orderId);
        order.Status = order.Status == "paid" ? "pending" : "paid";
        await db.SaveChangesAsync();
        await provider.Charge();
        await tx.CommitAsync();
    }
    public static async Task<List<OrderRow>> Latest(LabDb db, int take)
    {
        var rows = new List<OrderRow>();
        var orders = await db.Orders.OrderByDescending(o => o.Id).Take(take).ToListAsync();
        foreach (var order in orders)
            rows.Add(new OrderRow(order.Id, order.CreatedAt, await db.OrderLines.CountAsync(l => l.OrderId == order.Id)));
        return rows;
    }
    public static Task<List<Order>> Page(LabDb db, int page, int size) =>
        db.Orders.AsNoTracking().OrderByDescending(o => o.CreatedAt).ThenByDescending(o => o.Id)
            .Skip(page * size).Take(size).ToListAsync();
    public static IQueryable<Order> OfDay(LabDb db, DateTime day) =>
        db.Orders.AsNoTracking().Where(o => o.CreatedAt.Date == day);
}

public static class After
{
    public static async Task<bool> Reserve(LabDb db, long id)
    {
        var changed = await db.Products
            .Where(p => p.Id == id && p.Stock >= 1)
            .ExecuteUpdateAsync(s => s.SetProperty(p => p.Stock, p => p.Stock - 1));
        return changed == 1;
    }
    public static async Task<bool> UseCoupon(LabDb db, long customerId, string code)
    {
        var added = await db.Database.ExecuteSqlAsync(
            $"INSERT INTO coupon_uses (customer_id, code) VALUES ({customerId}, {code}) ON CONFLICT (customer_id, code) DO NOTHING");
        return added == 1;
    }
    public static async Task<bool> UseCouponCatch(LabDb db, long customerId, string code)
    {
        db.CouponUses.Add(new CouponUse { CustomerId = customerId, Code = code });
        try { await db.SaveChangesAsync(); return true; }
        catch (DbUpdateException e) when (e.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation }) { return false; }
    }
    public static async Task Pay(LabDb db, long orderId, IProvider provider)
    {
        var order = await db.Orders.AsNoTracking().SingleAsync(o => o.Id == orderId);
        await provider.Charge();
        await db.Orders.Where(o => o.Id == order.Id)
            .ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, "paid"));
    }
    public static Task<List<OrderRow>> Latest(LabDb db, int take) =>
        db.Orders.OrderByDescending(o => o.Id).Take(take)
            .Select(o => new OrderRow(o.Id, o.CreatedAt, o.Lines.Count))
            .ToListAsync();
    public static Task<List<Order>> Page(LabDb db, DateTime lastCreatedAt, long lastId, int size) =>
        db.Orders.AsNoTracking()
            .Where(o => EF.Functions.LessThan(
                ValueTuple.Create(o.CreatedAt, o.Id),
                ValueTuple.Create(lastCreatedAt, lastId)))
            .OrderByDescending(o => o.CreatedAt).ThenByDescending(o => o.Id)
            .Take(size).ToListAsync();
    public static IQueryable<Order> OfDay(LabDb db, DateTime day) =>
        db.Orders.AsNoTracking().Where(o => o.CreatedAt >= day && o.CreatedAt < day.AddDays(1));
}
