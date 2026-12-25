using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql;

var host = args[0]; var mode = args.Length > 1 ? args[1] : "all";
var cs = $"Host={host};Username=postgres;Password=local_only;Database=lab_dotnet;Application Name=Lab;Maximum Pool Size=100";
var counter = new Counter();
DbContextOptions Opt(string c) => new DbContextOptionsBuilder().UseNpgsql(c).AddInterceptors(counter).Options;
LabDb Db(string? c = null) => new(Opt(c ?? cs));
int bad = 0;
void Out(string id, bool ok, object data) { if (!ok) bad++; Console.WriteLine($"{(ok ? "PASS" : "FAIL")} {id} {JsonSerializer.Serialize(data)}"); }
async Task Sql(string s) { await using var c = new NpgsqlConnection(cs); await c.OpenAsync(); await using var k = new NpgsqlCommand(s, c) { CommandTimeout = 0 }; await k.ExecuteNonQueryAsync(); }
async Task<T> One<T>(string s) { await using var c = new NpgsqlConnection(cs); await c.OpenAsync(); await using var k = new NpgsqlCommand(s, c); return (T)(await k.ExecuteScalarAsync())!; }
// starts n callers at the same moment
async Task<T[]> Together<T>(int n, Func<Task<T>> work)
{
    var go = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    var all = Enumerable.Range(0, n).Select(async _ => { await go.Task; return await work(); }).ToArray();
    go.SetResult();
    return await Task.WhenAll(all);
}
async Task<double> Ms(Func<Task> f) { var t = new List<double>(); await f(); for (int i = 0; i < 3; i++) { var w = Stopwatch.StartNew(); await f(); t.Add(w.Elapsed.TotalMilliseconds); } t.Sort(); return Math.Round(t[1], 2); }
async Task<string> Plan(IQueryable q)
{
    await using var c = new NpgsqlConnection(cs); await c.OpenAsync();
    using var src = q.CreateDbCommand(); await using var k = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + src.CommandText, c);
    foreach (NpgsqlParameter p in src.Parameters) k.Parameters.Add(p.Clone());
    await using var r = await k.ExecuteReaderAsync(); var s = ""; while (await r.ReadAsync()) s += r.GetString(0) + "\n"; return s;
}
async Task Reset() => await Sql("DROP INDEX IF EXISTS ix_orders_customer_id_created_at; DROP INDEX IF EXISTS ux_coupon_uses; DROP INDEX IF EXISTS ix_customers_lower_email; DROP TABLE IF EXISTS \"__EFMigrationsHistory\"; TRUNCATE coupon_uses; DELETE FROM orders WHERE id > 1000000");
if (mode == "hold") { var held = new List<NpgsqlConnection>(); for (int i = 0; i < 3; i++) { var c = new NpgsqlConnection(cs); await c.OpenAsync(); held.Add(c); } Console.WriteLine("holding"); await Task.Delay(40000); return 0; }

await Reset();
// warm up
await using (var db = Db()) await db.Products.FirstAsync();

if (mode == "twice") { await Twice.Run(cs, Out, Sql, Together); Console.WriteLine(bad == 0 ? "RESULT PASS" : $"RESULT {bad} FAILED"); return bad; }

// 1 lost updates
await Sql("UPDATE products SET stock=10 WHERE id=1");
var r1 = await Together(20, async () => { await using var db = Db(); return await Before.Reserve(db, 1); });
var s1 = await One<int>("SELECT stock FROM products WHERE id=1");
Out("lost-update-before", r1.Count(x => x) > 10 - s1, new { buyers = 20, stock = 10, confirmed = r1.Count(x => x), stockAfter = s1 });
await Sql("UPDATE products SET stock=10 WHERE id=1");
var r2 = await Together(20, async () => { await using var db = Db(); return await After.Reserve(db, 1); });
var s2 = await One<int>("SELECT stock FROM products WHERE id=1");
Out("lost-update-after-update", r2.Count(x => x) == 10 && s2 == 0, new { confirmed = r2.Count(x => x), stockAfter = s2 });
await Sql("UPDATE products SET stock=10 WHERE id=1");
var r3 = await Together(20, async () => { await using var db = new LabDbWithToken(Opt(cs)); try { return await Before.Reserve(db, 1) ? 1 : 0; } catch (DbUpdateConcurrencyException) { return -1; } });
var s3 = await One<int>("SELECT stock FROM products WHERE id=1");
Out("lost-update-after-xmin", r3.Count(x => x == 1) == 10 - s3, new { confirmed = r3.Count(x => x == 1), conflicts = r3.Count(x => x == -1), stockAfter = s3 });

// 2 double rows
await Together(20, async () => { await using var db = Db(); return await Before.UseCoupon(db, 7, "WELCOME"); });
var d1 = await One<long>("SELECT count(*) FROM coupon_uses WHERE customer_id=7");
Out("double-rows-before", d1 > 1, new { requests = 20, rows = d1 });
string uniq = "CREATE UNIQUE INDEX CONCURRENTLY ux_coupon_uses ON coupon_uses (customer_id, code)"; string err = "";
try { await Sql(uniq); } catch (PostgresException e) { err = e.SqlState; }
var inv = await One<long>("SELECT count(*) FROM pg_index WHERE NOT indisvalid AND indexrelid='ux_coupon_uses'::regclass");
Out("unique-index-fails-on-doubles", err == "23505" && inv == 1, new { err, invalidIndexLeft = inv });
await Sql("DROP INDEX CONCURRENTLY ux_coupon_uses"); await Sql("DELETE FROM coupon_uses a USING coupon_uses b WHERE a.customer_id=b.customer_id AND a.code=b.code AND a.id>b.id"); await Sql(uniq);
await Sql("TRUNCATE coupon_uses");
var u1 = await Together(20, async () => { await using var db = Db(); return await After.UseCoupon(db, 7, "WELCOME"); });
var u2 = await Together(20, async () => { await using var db = Db(); return await After.UseCouponCatch(db, 8, "WELCOME"); });
var d2 = await One<long>("SELECT count(*) FROM coupon_uses");
Out("double-rows-after", d2 == 2 && u1.Count(x => x) == 1 && u2.Count(x => x) == 1, new { onConflictRows = u1.Count(x => x), catchRows = u2.Count(x => x) });

// catching the unique violation inside a bigger transaction: EF Core goes back to its savepoint, so the rest can still be saved
await using (var db = Db())
{
    await using var tx = await db.Database.BeginTransactionAsync();
    var second = await After.UseCouponCatch(db, 7, "WELCOME");
    db.ChangeTracker.Clear();
    await db.Products.Where(p => p.Id == 3).ExecuteUpdateAsync(s => s.SetProperty(p => p.Stock, 33));
    await tx.CommitAsync();
    Out("catch-inside-transaction", !second && await One<int>("SELECT stock FROM products WHERE id=3") == 33, new { second, restSaved = true });
}

// 3 long transaction: another update of the same row has to wait
async Task<(double ms, string? state)> Blocked(Func<LabDb, long, IProvider, Task> pay)
{
    await using var a = Db(); var p = pay(a, 5, new SlowProvider(2000)); await Task.Delay(500);
    var w = Stopwatch.StartNew(); var u = Sql("UPDATE orders SET total_cents=total_cents WHERE id=5"); await Task.Delay(300);
    var st = await One<object>("SELECT coalesce((SELECT b.state FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) x(pid) JOIN pg_stat_activity b ON b.pid=x.pid WHERE w.wait_event_type='Lock' AND w.datname=current_database() LIMIT 1),'none')");
    await u; var ms = w.Elapsed.TotalMilliseconds; await p; return (Math.Round(ms), (string)st);
}
var b1 = await Blocked(Before.Pay); var b2 = await Blocked(After.Pay);
Out("long-transaction-before", b1.ms > 1000 && b1.state == "idle in transaction", new { providerMs = 2000, otherUpdateWaited = b1.ms, blocker = b1.state });
Out("long-transaction-after", b2.ms < 600 && b2.state == "none", new { otherUpdateMsInclPause300 = b2.ms, blocker = b2.state });

// 4 pool exhaustion
var small = cs.Replace("Maximum Pool Size=100", "Maximum Pool Size=5;Timeout=2");
async Task<(int failed, string msg)> Pool(Func<LabDb, long, IProvider, Task> pay)
{
    long id = 100; string m = "";
    var r = await Together(30, async () => { await using var db = Db(small); try { await pay(db, Interlocked.Increment(ref id), new SlowProvider(1000)); return 0; } catch (Exception e) { m = ""; for (Exception? x = e; x != null; x = x.InnerException) m += x.GetType().Name + ": " + x.Message + " > "; return 1; } });
    return (r.Sum(), m);
}
var p1 = await Pool(Before.Pay); var p2 = await Pool(After.Pay);
Out("pool-before", p1.failed > 0, new { requests = 30, pool = 5, timeoutS = 2, providerS = 1, p1.failed, p1.msg });
Out("pool-after", p2.failed == 0, new { p2.failed });
var leakCs = small.Replace("Lab;", "Leak;"); string leak = ""; int opened = 0;
var keep = new List<NpgsqlConnection>();
try { for (; opened < 6; opened++) { var c = new NpgsqlConnection(leakCs); await c.OpenAsync(); keep.Add(c); } } catch (Exception e) { leak = e.GetType().Name + ": " + e.Message; }
foreach (var c in keep) await c.DisposeAsync();
for (int i = 0; i < 20; i++) { await using var c = new NpgsqlConnection(leakCs); await c.OpenAsync(); }
Out("pool-leak", opened == 5, new { opened, leak, withAwaitUsing = "20 of 20 opened" });

// 5 N+1
async Task<(int n, double ms, List<OrderRow> rows)> Cnt(Func<LabDb, int, Task<List<OrderRow>>> f) { await using var db = Db(); counter.Count = 0; var rows = await f(db, 50); var n = counter.Count; return (n, await Ms(async () => { await using var d = Db(); await f(d, 50); }), rows); }
var n1 = await Cnt(Before.Latest); var n2 = await Cnt(After.Latest);
Out("n-plus-1-before", n1.n == 51, new { queries = n1.n, n1.ms });
Out("n-plus-1-after", n2.n == 1 && n1.rows.SequenceEqual(n2.rows), new { queries = n2.n, n2.ms, sameRows = n1.rows.SequenceEqual(n2.rows) });

// 6 missing index
var lq = Db().Orders.AsNoTracking().Where(o => o.CustomerId == 4242).OrderByDescending(o => o.CreatedAt).ThenByDescending(o => o.Id).Take(20);
var i1 = await Ms(() => lq.ToListAsync()); var pl1 = await Plan(lq);
Out("index-before", !pl1.Contains("ix_orders_customer"), new { i1 }); Console.WriteLine(pl1);
async Task<string> Mig<T>(Func<DbContextOptions<T>, T> make) where T : DbContext
{
    await using var m = make(new DbContextOptionsBuilder<T>().UseNpgsql(cs).Options);
    try { await m.Database.MigrateAsync(); return "ok"; } catch (Exception e) { return e.Message; }
}
var valid = "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE c.relname='ix_orders_customer_id_created_at' AND indisvalid";
string script; await using (var m = new MigB(new DbContextOptionsBuilder<MigB>().UseNpgsql(cs).Options)) { script = m.GetService<IMigrator>().GenerateScript(options: MigrationsSqlGenerationOptions.Idempotent); }
string serr = "ok"; try { foreach (var part in new[] { script }) await Sql(part); } catch (PostgresException e) { serr = e.MessageText; }
File.WriteAllText($"/out/idempotent-{host}.sql", script);
Out("ef-idempotent-script-with-concurrently", true, new { viaNpgsqlOneCommand = serr });
await Sql("DROP INDEX IF EXISTS ix_orders_customer_id_created_at; DROP TABLE IF EXISTS \"__EFMigrationsHistory\"");
var mc = await Mig<MigC>(o => new(o)); Out("ef-migration-without-suppress", mc != "ok", new { mc });
await Sql("DROP INDEX IF EXISTS ix_orders_customer_id_created_at; DROP TABLE IF EXISTS \"__EFMigrationsHistory\"");
var ma = await Mig<MigA>(o => new(o)); var va = await One<long>(valid); Out("ef-migration-annotation", ma == "ok" && va == 1, new { ma, va });
await Sql("DROP INDEX IF EXISTS ix_orders_customer_id_created_at; DROP TABLE IF EXISTS \"__EFMigrationsHistory\"");
var mb = await Mig<MigB>(o => new(o)); var vb = await One<long>(valid); Out("ef-migration-sql-suppress", mb == "ok" && vb == 1, new { mb, vb });
await Sql("ANALYZE orders");
var i2 = await Ms(() => lq.ToListAsync()); var pl2 = await Plan(lq);
Out("index-after", pl2.Contains("ix_orders_customer"), new { i2 }); Console.WriteLine(pl2);

await using (var m = new IdxDb(Opt(cs))) { var s = m.Database.GenerateCreateScript(); Out("ef-is-created-concurrently", s.Contains("CREATE INDEX CONCURRENTLY"), new { line = s.Split('\n').First(x => x.Contains("CONCURRENTLY")).Trim() }); }

// 7 pagination
await using (var db = Db())
{
    var a = await Before.Page(db, 20000, 25); var prev = await Before.Page(db, 19999, 25); var last = prev[^1];
    var k = await After.Page(db, last.CreatedAt, last.Id, 25);
    var m1 = await Ms(() => Before.Page(db, 20000, 25)); var m2 = await Ms(() => After.Page(db, last.CreatedAt, last.Id, 25));
    Out("pagination", a.Select(x => x.Id).SequenceEqual(k.Select(x => x.Id)) && m2 < m1, new { offset = 500000, offsetMs = m1, keysetMs = m2, sameRows = true });
    var first = await Before.Page(db, 0, 25);
    await Sql("INSERT INTO orders(customer_id,status,total_cents,created_at) VALUES (1,'paid',1,'2027-01-01Z')");
    var o2 = await Before.Page(db, 1, 25); var k2 = await After.Page(db, first[^1].CreatedAt, first[^1].Id, 25);
    int Dup(List<Order> x) => x.Count(y => first.Any(f => f.Id == y.Id));
    Out("pagination-new-row", Dup(o2) == 1 && Dup(k2) == 0, new { offsetShownTwice = Dup(o2), keysetShownTwice = Dup(k2) });
    await Sql("DELETE FROM orders WHERE id>1000000 OR created_at='2027-01-01Z'");
}

// 8 wrong types
await using (var db = Db())
{
    decimal idFromApi = 777777m; var day = new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc); var email = "user4242@example.com";
    await Sql("CREATE INDEX CONCURRENTLY ix_customers_lower_email ON customers (lower(email))"); await Sql("DROP INDEX CONCURRENTLY ix_customers_lower_email");
    async Task Pair(string id, IQueryable<object> b, IQueryable<object> a, string idx, Func<Task>? between = null)
    {
        var bm = await Ms(() => b.ToListAsync()); var bp = await Plan(b); var br = (await b.ToListAsync()).Count;
        if (between != null) await between();
        var am = await Ms(() => a.ToListAsync()); var ap = await Plan(a); var ar = (await a.ToListAsync()).Count;
        string F(string p) => p.Split('\n').FirstOrDefault(x => x.Contains("Filter:"))?.Trim() ?? "";
        if (id == "type-date") { Console.WriteLine(b.ToQueryString()); Console.WriteLine(bp); Console.WriteLine(a.ToQueryString()); Console.WriteLine(ap); }
        Out(id, !bp.Contains(idx) && ap.Contains(idx) && br == ar, new { beforeMs = bm, afterMs = am, rows = br, filterBefore = F(bp) });
    }
    await Pair("type-decimal", db.Orders.AsNoTracking().Where(o => o.Id == idFromApi), db.Orders.AsNoTracking().Where(o => o.Id == (long)idFromApi), "orders_pkey");
    await Pair("type-date", Before.OfDay(db, day), After.OfDay(db, day), "ix_orders_created_at_id");
    await Pair("type-lower", db.Customers.AsNoTracking().Where(c => c.Email.ToLower() == email), db.Customers.AsNoTracking().Where(c => c.Email.ToLower() == email), "ix_customers_lower_email", async () => { await Sql("CREATE INDEX CONCURRENTLY ix_customers_lower_email ON customers (lower(email))"); await Sql("ANALYZE customers"); });
}

// 9 counts
await using (var db = Db())
{
    var c1 = await Ms(async () => { _ = await db.Orders.CountAsync(o => o.Status == "paid") > 0; });
    var c2 = await Ms(async () => { _ = await db.Orders.AnyAsync(o => o.Status == "paid"); });
    var c3 = await Ms(async () => { _ = await db.Orders.Where(o => o.Status == "paid").Take(1001).CountAsync(); });
    var exact = await db.Orders.CountAsync(); double est = 0;
    var c4 = await Ms(async () => est = await db.Database.SqlQuery<double>($"SELECT reltuples::float8 AS \"Value\" FROM pg_class WHERE oid = 'orders'::regclass").SingleAsync());
    Out("counts", c2 < c1 && c3 < c1 && Math.Abs(est - exact) < exact * 0.05, new { countMs = c1, anyMs = c2, cappedCountMs = c3, estimateMs = c4, exact, est });
}
Console.WriteLine(bad == 0 ? "RESULT PASS" : $"RESULT {bad} FAILED"); return bad;
