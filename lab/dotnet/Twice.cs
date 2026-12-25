using System.Data.Common;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;

public class Refused : Exception;
// counts the charges; "then" runs after the wait, so that a call can be refused or lost
public class CountingProvider(int ms, Func<Task>? then = null) : IProvider
{
    public int Charges;
    public async Task Charge() { await Task.Delay(ms); if (then != null) await then(); Interlocked.Increment(ref Charges); }
}
// the commit reaches the database, but its answer gets lost once
public class LostCommitAnswer : DbTransactionInterceptor
{
    int lost;
    public override Task TransactionCommittedAsync(DbTransaction t, TransactionEndEventData d, CancellationToken c = default) =>
        Interlocked.Exchange(ref lost, 1) == 0 ? throw new NpgsqlException("commit answer lost", new IOException()) : Task.CompletedTask;
}
public class WideOrder
{
    public long Id { get; set; } public long CustomerNumber { get; set; } public string FirstName { get; set; } = ""; public string LastName { get; set; } = "";
    public string Street { get; set; } = ""; public long HouseNumber { get; set; } public string PostalCode { get; set; } = ""; public string City { get; set; } = "";
    public string Country { get; set; } = ""; public string EmailAddress { get; set; } = ""; public string PhoneNumber { get; set; } = "";
    public decimal TotalAmount { get; set; } public DateTime CreatedAt { get; set; } public string Remarks { get; set; } = "";
}
public class WideDb(DbContextOptions<WideDb> o) : DbContext(o) { public DbSet<WideOrder> WideOrders => Set<WideOrder>(); }

public static class PayBefore
{
    // one charge, but the row is locked during the call
    public static async Task PayInLock(LabDb db, long orderId, IProvider provider)
    {
        await using var tx = await db.Database.BeginTransactionAsync();
        var order = await db.Orders.FromSql($"SELECT * FROM orders WHERE id = {orderId} FOR UPDATE").SingleAsync();
        if (order.Status != "pending") return;
        await provider.Charge();
        order.Status = "paid";
        await db.SaveChangesAsync();
        await tx.CommitAsync();
    }
}
public static class PayAfter
{
    public static async Task Pay(LabDb db, long orderId, IProvider provider)
    {
        var mine = await db.Orders.Where(o => o.Id == orderId && o.Status == "pending")
            .ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, "paying")) == 1;
        if (!mine) return;
        try { await provider.Charge(); }
        catch (Refused)
        {
            await db.Orders.Where(o => o.Id == orderId && o.Status == "paying").ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, "pending"));
            return;
        }
        await db.Orders.Where(o => o.Id == orderId && o.Status == "paying").ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, "paid"));
    }
    // the same claim, but in a transaction that stays open during the call
    public static async Task PayClaimNotCommitted(LabDb db, long orderId, IProvider provider)
    {
        await using var tx = await db.Database.BeginTransactionAsync();
        await Pay(db, orderId, provider);
        await tx.CommitAsync();
    }
}
public static class PointsBefore
{
    public static async Task Run(LabDb db, long orderId, long customerId, Func<Task> mail)
    {
        await db.LoyaltyAccounts.Where(a => a.Id == customerId).ExecuteUpdateAsync(s => s.SetProperty(a => a.Points, a => a.Points + 10));
        await mail();
    }
}
public static class PointsAfter
{
    public static async Task<bool> Add(LabDb db, long orderId, long customerId, Action? crash = null)
    {
        await using var tx = await db.Database.BeginTransactionAsync();
        var key = $"points-order-{orderId}";
        var isNew = await db.Database.ExecuteSqlAsync(
            $"INSERT INTO done_works (work_key) VALUES ({key}) ON CONFLICT (work_key) DO NOTHING") == 1;
        if (isNew)
            await db.LoyaltyAccounts.Where(a => a.Id == customerId).ExecuteUpdateAsync(s => s.SetProperty(a => a.Points, a => a.Points + 10));
        crash?.Invoke();
        await tx.CommitAsync();
        return isNew;
    }
    public static async Task Run(LabDb db, long orderId, long customerId, Func<Task> mail)
    {
        await Add(db, orderId, customerId);
        await mail(); // not skipped on the second run: only the points are
    }
}
public static class Basket
{
    public static async Task Reserve(LabDb db, IEnumerable<long> productIds)
    {
        await using var tx = await db.Database.BeginTransactionAsync();
        foreach (var id in productIds)
        {
            await db.Products.Where(p => p.Id == id && p.Stock >= 1).ExecuteUpdateAsync(s => s.SetProperty(p => p.Stock, p => p.Stock - 1));
            await Task.Delay(100);
        }
        await tx.CommitAsync();
    }
    public static Task ReserveSorted(LabDb db, IEnumerable<long> productIds) => Reserve(db, productIds.Order());
}

public static class Twice
{
    public static async Task Run(string cs, Action<string, bool, object> report, Func<string, Task> sql, Func<int, Func<Task<int>>, Task<int[]>> together)
    {
        LabDb Db() => new(new DbContextOptionsBuilder().UseNpgsql(cs).Options);
        async Task<T> One<T>(string s) { await using var c = new NpgsqlConnection(cs); await c.OpenAsync(); await using var k = new NpgsqlCommand(s, c); return (T)(await k.ExecuteScalarAsync())!; }
        Task Pending() => sql("UPDATE orders SET status='pending' WHERE id=200");
        Task<string> Status() => One<string>("SELECT status FROM orders WHERE id=200");
        async Task<(int charges, string status, double otherMs)> Clicks(int n, Func<LabDb, long, IProvider, Task> pay)
        {
            await Pending(); var p = new CountingProvider(1500);
            var all = together(n, async () => { await using var db = Db(); await pay(db, 200, p); return 0; });
            await Task.Delay(400); var w = Stopwatch.StartNew(); await sql("UPDATE orders SET total_cents=total_cents WHERE id=200"); var ms = w.Elapsed.TotalMilliseconds;
            await all; return (p.Charges, await Status(), Math.Round(ms));
        }
        await using (var db = Db()) await db.Orders.FirstAsync();

        // one order, more clicks
        var a = await Clicks(2, PayBefore.PayInLock); report("pay-in-lock", a.charges == 1 && a.otherMs > 700, new { clicks = 2, a.charges, a.status, otherUpdateMs = a.otherMs });
        a = await Clicks(2, After.Pay); report("pay-lock-removed-no-claim", a.charges == 2, new { clicks = 2, a.charges, a.status, otherUpdateMs = a.otherMs });
        a = await Clicks(2, PayAfter.Pay); report("pay-claim", a.charges == 1 && a.status == "paid" && a.otherMs < 500, new { clicks = 2, a.charges, a.status, otherUpdateMs = a.otherMs });
        a = await Clicks(20, PayAfter.Pay); report("pay-claim-20", a.charges == 1 && a.status == "paid" && a.otherMs < 500, new { clicks = 20, a.charges, a.status, otherUpdateMs = a.otherMs });
        a = await Clicks(2, PayAfter.PayClaimNotCommitted); report("pay-claim-not-committed-locks-again", a.charges == 1 && a.otherMs > 700, new { clicks = 2, a.charges, a.status, otherUpdateMs = a.otherMs });
        await Pending(); var no = new CountingProvider(10, () => throw new Refused()); await using (var db = Db()) await PayAfter.Pay(db, 200, no);
        var st = await Status(); var yes = new CountingProvider(10); await using (var db = Db()) await PayAfter.Pay(db, 200, yes);
        report("pay-refused-then-again", st == "pending" && yes.Charges == 1 && await Status() == "paid", new { afterRefusal = st, secondTry = await Status() });
        await Pending(); var gone = new CountingProvider(10, () => throw new TimeoutException()); await using (var db = Db()) { try { await PayAfter.Pay(db, 200, gone); } catch (TimeoutException) { } }
        st = await Status(); yes = new CountingProvider(10); await using (var db = Db()) await PayAfter.Pay(db, 200, yes);
        report("pay-timeout-stays-paying", st == "paying" && yes.Charges == 0, new { afterTimeout = st, chargesOfNextClick = yes.Charges });

        // the last step fails once and the job runs again
        async Task<(int points, int mails)> Job(Func<LabDb, long, long, Func<Task>, Task> job)
        {
            await sql("TRUNCATE done_works, loyalty_accounts; INSERT INTO loyalty_accounts VALUES (1, 0)"); int tries = 0, mails = 0;
            for (var again = true; again;)
                try { await using var db = Db(); await job(db, 300, 1, () => { if (++tries == 1) throw new IOException("mail server gone"); mails++; return Task.CompletedTask; }); again = false; } catch (IOException) { }
            return (await One<int>("SELECT points FROM loyalty_accounts WHERE id=1"), mails);
        }
        var j = await Job(PointsBefore.Run); report("points-retry-before", j.points == 20, new { right = 10, j.points, j.mails });
        j = await Job(PointsAfter.Run); report("points-retry-after", j is (10, 1), new { right = 10, j.points, j.mails });
        await sql("TRUNCATE done_works; UPDATE loyalty_accounts SET points=0");
        var t = await together(20, async () => { await using var db = Db(); return await PointsAfter.Add(db, 301, 1) ? 1 : 0; });
        var pts = await One<int>("SELECT points FROM loyalty_accounts WHERE id=1"); report("points-20-at-once", pts == 10 && t.Sum() == 1, new { right = 10, points = pts });
        await sql("TRUNCATE done_works; UPDATE loyalty_accounts SET points=0");
        await using (var db = Db()) { try { await PointsAfter.Add(db, 302, 1, () => throw new IOException()); } catch (IOException) { } }
        var mid = await One<int>("SELECT points FROM loyalty_accounts WHERE id=1"); await using (var db = Db()) await PointsAfter.Add(db, 302, 1);
        pts = await One<int>("SELECT points FROM loyalty_accounts WHERE id=1"); report("points-crash-before-commit", mid == 0 && pts == 10, new { afterCrash = mid, afterRetry = pts });

        // EnableRetryOnFailure and a lost commit answer
        async Task<long> Retried(bool withKey)
        {
            await sql("TRUNCATE done_works; DELETE FROM orders WHERE id > 1000000");
            await using var db = new LabDb(new DbContextOptionsBuilder().UseNpgsql(cs, o => o.EnableRetryOnFailure()).AddInterceptors(new LostCommitAnswer()).Options);
            await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
            {
                db.ChangeTracker.Clear();
                await using var tx = await db.Database.BeginTransactionAsync();
                if (!withKey || await db.Database.ExecuteSqlAsync($"INSERT INTO done_works (work_key) VALUES ('request-1') ON CONFLICT (work_key) DO NOTHING") == 1)
                {
                    db.Orders.Add(new Order { CustomerId = 1, Status = "pending", TotalCents = 1, CreatedAt = DateTime.UtcNow });
                    await db.SaveChangesAsync();
                }
                await tx.CommitAsync();
            });
            return await One<long>("SELECT count(*) FROM orders WHERE id > 1000000");
        }
        var x1 = await Retried(false); var x2 = await Retried(true); await sql("DELETE FROM orders WHERE id > 1000000");
        report("retry-on-failure-before", x1 == 2, new { orders = 1, rows = x1 }); report("retry-on-failure-after", x2 == 1, new { orders = 1, rows = x2 });

        // baskets A,B and B,A
        async Task<(int deadlocks, int sold, string error)> Baskets(int n, Func<LabDb, IEnumerable<long>, Task> reserve)
        {
            await sql("UPDATE products SET stock=1000 WHERE id IN (10,11)"); int i = 0; string err = "";
            var r = await together(n, async () =>
            {
                long[] ids = Interlocked.Increment(ref i) % 2 == 0 ? [10, 11] : [11, 10];
                await using var db = Db();
                try { await reserve(db, ids); return 0; }
                catch (Exception e) when ((e as PostgresException ?? e.InnerException as PostgresException)?.SqlState == PostgresErrorCodes.DeadlockDetected) { err = e.GetType().Name + " > " + (e as PostgresException ?? (PostgresException)e.InnerException!).MessageText; return 1; }
            });
            return (r.Sum(), 2000 - await One<int>("SELECT sum(stock)::int FROM products WHERE id IN (10,11)"), err);
        }
        foreach (var n in new[] { 2, 20 })
        {
            var d = await Baskets(n, Basket.Reserve); report($"deadlock-before-{n}", d.deadlocks > 0 && d.sold == 2 * (n - d.deadlocks), new { baskets = n, d.deadlocks, d.sold, d.error });
            d = await Baskets(n, Basket.ReserveSorted); report($"deadlock-after-{n}", d.deadlocks == 0 && d.sold == 2 * n, new { baskets = n, d.deadlocks, d.sold });
        }

        // real EF Core queries on 14 columns, for texts.sh: one with parameters, one with the values written in the query
        await using (var db = new WideDb(new DbContextOptionsBuilder<WideDb>().UseNpgsql(cs.Replace("lab_dotnet", "lab_sql")).Options))
        {
            var name = "LEAKTEXT-parameter"; long number = 7654321;
            for (var i = 0; i < 3; i++)
            {
                await db.WideOrders.AsNoTracking().Where(w => w.LastName == name && w.HouseNumber > number).OrderByDescending(w => w.CreatedAt).Take(20).ToListAsync();
                await db.WideOrders.AsNoTracking().Where(w => w.EmailAddress == "LEAKTEXT-constant" && w.HouseNumber > 7654321).ToListAsync();
            }
            Console.WriteLine(db.WideOrders.Where(w => w.LastName == name).ToQueryString());
        }
    }
}
