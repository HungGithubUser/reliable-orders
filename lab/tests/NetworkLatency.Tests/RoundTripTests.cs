using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit.Abstractions;

namespace NetworkLatency.Tests;

// How many network round trips does each everyday Npgsql / EF Core operation make? Measured, not read from the source:
// every operation runs first with no added latency, then with a fixed delay (Latency) added by Toxiproxy to everything
// PostgreSQL sends back. The extra time divided by the delay is the number of round trips.
// On localhost nobody sees these; with the database in another zone or region each one costs 1 to 100 ms.
[Collection("toxiproxy")]
public sealed class RoundTripTests(ToxiproxyFixture fx, ITestOutputHelper output)
{
    const int Latency = 100;       // ms added to every server-to-client chunk
    const int BaselineRuns = 5;
    const int LatencyRuns = 3;
    const int SeededOrders = 10;

    void Log(string s) => output.WriteLine(s);

    public sealed class Order
    {
        public Guid Id { get; set; }
        public string Customer { get; set; } = "";
        public int Total { get; set; }
        public List<OrderLine> Lines { get; set; } = [];
        public List<Payment> Payments { get; set; } = [];
    }
    public sealed class OrderLine { public int Id { get; set; } public Guid OrderId { get; set; } public string Sku { get; set; } = ""; }
    public sealed class Payment { public int Id { get; set; } public Guid OrderId { get; set; } public int Amount { get; set; } }
    public sealed class OutboxMessage { public Guid Id { get; set; } public string Type { get; set; } = ""; public string Payload { get; set; } = ""; }

    public sealed class ShopDb(string cs, bool retry = false) : DbContext
    {
        public DbSet<Order> Orders => Set<Order>();
        public DbSet<OrderLine> Lines => Set<OrderLine>();
        public DbSet<Payment> Payments => Set<Payment>();
        public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) =>
            b.UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); });
    }

    sealed record Scenario(string Name, int? Expected, Func<Stopwatch, Task> Run);

    static Order NewOrder() => new() { Id = Guid.NewGuid(), Customer = "c", Total = 1 };
    static OutboxMessage NewOutbox() => new() { Id = Guid.NewGuid(), Type = "OrderPlaced", Payload = "{}" };

    [Fact]
    public async Task Round_trips_per_operation()
    {
        await fx.SetLatencyAsync(0);
        var cs = fx.ProxiedConnectionString + ";Application Name=roundtrips";
        var unpooled = fx.ProxiedConnectionString + ";Application Name=unpooled;Pooling=false";
        var unpooledNoSsl = unpooled + ";SSL Mode=Disable";

        List<Guid> ids = [];
        await using (var seed = new ShopDb(fx.DirectConnectionString))
        {
            await seed.Database.EnsureCreatedAsync();
            for (var i = 0; i < SeededOrders; i++)
            {
                var o = NewOrder();
                o.Lines = [new() { Sku = "a" }, new() { Sku = "b" }, new() { Sku = "c" }];
                o.Payments = [new() { Amount = 1 }, new() { Amount = 2 }];
                seed.Add(o);
                ids.Add(o.Id);
            }
            await seed.SaveChangesAsync();
        }
        var id = ids[0];

        // Raw Npgsql on a warm pooled connection.
        async Task Raw(Stopwatch sw, Func<NpgsqlConnection, Task> op)
        {
            await using var c = new NpgsqlConnection(cs);
            await c.OpenAsync();
            sw.Start();
            await op(c);
            sw.Stop();
        }
        // EF Core the way an application uses it: a new context, the connection comes from the warm pool.
        async Task Ef(Stopwatch sw, Func<ShopDb, Task> op, bool retry = false)
        {
            await using var db = new ShopDb(cs, retry);
            sw.Start();
            await op(db);
            sw.Stop();
        }
        static NpgsqlCommand Insert(NpgsqlConnection c, NpgsqlTransaction? tx = null) =>
            new("insert into \"Outbox\" (\"Id\", \"Type\", \"Payload\") values (gen_random_uuid(), 'x', '{}')", c, tx);

        Scenario[] scenarios =
        [
            // ---- connections ----
            new("open: first connection of a new pool (also loads the type catalog)", 5, async sw =>
            {
                await using var c = new NpgsqlConnection(fx.ProxiedConnectionString + ";Application Name=pool-" + Guid.NewGuid().ToString("N"));
                sw.Start();
                await c.OpenAsync();
                sw.Stop();
            }),
            new("open: new physical connection (SSL Mode=Prefer, the default; server has no TLS)", 4, async sw =>
            {
                await using var c = new NpgsqlConnection(unpooled);
                sw.Start();
                await c.OpenAsync();
                sw.Stop();
            }),
            new("open: new physical connection (SSL Mode=Disable)", 3, async sw =>
            {
                await using var c = new NpgsqlConnection(unpooledNoSsl);
                sw.Start();
                await c.OpenAsync();
                sw.Stop();
            }),
            new("open + close from a warm pool", 0, async sw =>
            {
                sw.Start();
                await using (var c = new NpgsqlConnection(cs)) await c.OpenAsync();
                sw.Stop();
            }),

            // ---- raw Npgsql ----
            new("Npgsql: SELECT 1", 1, sw => Raw(sw, c => new NpgsqlCommand("select 1", c).ExecuteScalarAsync())),
            new("Npgsql: BeginTransaction only (no command yet)", 0, sw => Raw(sw, async c =>
            {
                await using var tx = await c.BeginTransactionAsync();
                sw.Stop();   // the rollback on dispose is not part of this measurement
            })),
            new("Npgsql: BeginTransaction + 1 insert + Commit", 2, sw => Raw(sw, async c =>
            {
                await using var tx = await c.BeginTransactionAsync();
                await Insert(c, tx).ExecuteNonQueryAsync();
                await tx.CommitAsync();
            })),
            new("Npgsql: 3 inserts, one command each", 3, sw => Raw(sw, async c =>
            {
                for (var i = 0; i < 3; i++) await Insert(c).ExecuteNonQueryAsync();
            })),
            new("Npgsql: 3 inserts in one NpgsqlBatch", 1, sw => Raw(sw, async c =>
            {
                await using var batch = new NpgsqlBatch(c);
                for (var i = 0; i < 3; i++) batch.BatchCommands.Add(new NpgsqlBatchCommand(Insert(c).CommandText));
                await batch.ExecuteNonQueryAsync();
            })),

            // ---- EF Core writes ----
            new("EF: SaveChanges, 1 new row", 1, sw => Ef(sw, async db => { db.Add(NewOrder()); await db.SaveChangesAsync(); })),
            new("EF: SaveChanges, 100 new rows", 2, sw => Ef(sw, async db =>
            {
                for (var i = 0; i < 100; i++) db.Add(NewOrder());
                await db.SaveChangesAsync();
            })),
            new("EF: 20 x (Add + SaveChanges)", 20, sw => Ef(sw, async db =>
            {
                for (var i = 0; i < 20; i++) { db.Add(NewOrder()); await db.SaveChangesAsync(); }
            })),
            new("EF: SaveChanges, order + outbox row (the outbox pattern)", 2, sw => Ef(sw, async db =>
            {
                db.Add(NewOrder()); db.Add(NewOutbox());
                await db.SaveChangesAsync();
            })),
            new("EF: BeginTransaction + SaveChanges (1 row) + Commit", 4, sw => Ef(sw, async db =>
            {
                await using var tx = await db.Database.BeginTransactionAsync();
                db.Add(NewOrder());
                await db.SaveChangesAsync();
                await tx.CommitAsync();
            })),
            new("EF: BeginTransaction + 2 x SaveChanges (1 row each) + Commit", 7, sw => Ef(sw, async db =>
            {
                await using var tx = await db.Database.BeginTransactionAsync();
                db.Add(NewOrder());
                await db.SaveChangesAsync();
                db.Add(NewOutbox());
                await db.SaveChangesAsync();
                await tx.CommitAsync();
            })),
            new("EF: same, with AutoSavepointsEnabled = false", 3, sw => Ef(sw, async db =>
            {
                db.Database.AutoSavepointsEnabled = false;
                await using var tx = await db.Database.BeginTransactionAsync();
                db.Add(NewOrder());
                await db.SaveChangesAsync();
                db.Add(NewOutbox());
                await db.SaveChangesAsync();
                await tx.CommitAsync();
            })),
            new("EF + EnableRetryOnFailure: SaveChanges, 1 new row", 1, sw => Ef(sw, async db =>
            {
                db.Add(NewOrder());
                await db.SaveChangesAsync();
            }, retry: true)),
            new("EF + EnableRetryOnFailure: ExecuteInTransactionAsync(order + outbox row)", 4, sw => Ef(sw, async db =>
            {
                var order = NewOrder();
                await db.Database.CreateExecutionStrategy().ExecuteInTransactionAsync(
                    async ct =>
                    {
                        db.Add(order); db.Add(NewOutbox());
                        await db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct);
                    },
                    ct => db.Orders.AsNoTracking().AnyAsync(o => o.Id == order.Id, ct));
                db.ChangeTracker.AcceptAllChanges();
            }, retry: true)),
            new("EF: load 1 order, change it, SaveChanges", 2, sw => Ef(sw, async db =>
            {
                var o = await db.Orders.SingleAsync(x => x.Id == id);
                o.Total++;
                await db.SaveChangesAsync();
            })),
            new("EF: ExecuteUpdateAsync", 1, sw => Ef(sw, db =>
                db.Orders.Where(x => x.Id == id).ExecuteUpdateAsync(s => s.SetProperty(x => x.Total, x => x.Total + 1)))),
            new("EF: check-then-insert (AnyAsync, then SaveChanges 1 row)", 2, sw => Ef(sw, async db =>
            {
                var newId = Guid.NewGuid();
                if (!await db.Orders.AnyAsync(x => x.Id == newId))
                {
                    db.Add(new Order { Id = newId, Customer = "c" });
                    await db.SaveChangesAsync();
                }
            })),

            // ---- EF Core reads ----
            new("EF: SingleAsync by id", 1, sw => Ef(sw, db => db.Orders.AsNoTracking().SingleAsync(x => x.Id == id))),
            new("EF: FindAsync twice for the same id (second is tracked)", 1, sw => Ef(sw, async db =>
            {
                await db.Orders.FindAsync(id);
                await db.Orders.FindAsync(id);
            })),
            new("EF: order + Include(Lines) + Include(Payments), single query", 1, sw => Ef(sw, db =>
                db.Orders.AsNoTracking().Include(x => x.Lines).Include(x => x.Payments).SingleAsync(x => x.Id == id))),
            new("EF: same with AsSplitQuery", 3, sw => Ef(sw, db =>
                db.Orders.AsNoTracking().Include(x => x.Lines).Include(x => x.Payments).AsSplitQuery().SingleAsync(x => x.Id == id))),
            new($"EF: N+1, {SeededOrders} orders then the lines of each", SeededOrders + 1, sw => Ef(sw, async db =>
            {
                var orders = await db.Orders.Where(x => ids.Contains(x.Id)).ToListAsync();
                foreach (var o in orders) await db.Entry(o).Collection(x => x.Lines).LoadAsync();
            })),
        ];

        // Phase 1: no added latency. The first run of each scenario warms up the pool, the EF model and the query cache.
        var baseline = new double[scenarios.Length];
        for (var i = 0; i < scenarios.Length; i++)
        {
            await Measure(scenarios[i]);
            baseline[i] = Median(await Repeat(scenarios[i], BaselineRuns));
        }

        // Phase 2: the same scenarios with the delay.
        await fx.SetLatencyAsync(Latency);
        var slow = new double[scenarios.Length][];
        try
        {
            for (var i = 0; i < scenarios.Length; i++) slow[i] = await Repeat(scenarios[i], LatencyRuns);
        }
        finally
        {
            await fx.SetLatencyAsync(0);
        }

        Log($"Added latency: {Latency} ms per server-to-client chunk. Baseline = median of {BaselineRuns} runs without it.");
        Log($"{"scenario",-84} {"baseline ms",11} {"runs with latency, ms",-24} {"round trips",11}");
        var failures = new List<string>();
        for (var i = 0; i < scenarios.Length; i++)
        {
            var trips = (Median(slow[i]) - baseline[i]) / Latency;
            Log($"{scenarios[i].Name,-84} {baseline[i],11:F1} {string.Join(" / ", slow[i].Select(x => x.ToString("F0"))),-24} {trips,11:F1}");
            if (scenarios[i].Expected is { } e && (int)Math.Round(trips) != e)
                failures.Add($"{scenarios[i].Name}: expected {e} round trips, measured {trips:F1}");
        }
        Assert.True(failures.Count == 0, string.Join("\n", failures));
    }

    // A burst of requests right after a deploy: the pool is empty, so every request first opens a physical connection.
    [Fact]
    public async Task Burst_on_a_cold_pool_versus_a_warm_pool()
    {
        const int Requests = 20;
        await fx.SetLatencyAsync(0);
        var cs = fx.ProxiedConnectionString + ";Application Name=burst-" + Guid.NewGuid().ToString("N");

        async Task<(double wall, double[] each)> Burst()
        {
            var wall = Stopwatch.StartNew();
            var each = await Task.WhenAll(Enumerable.Range(0, Requests).Select(async _ =>
            {
                var sw = Stopwatch.StartNew();
                await using var c = new NpgsqlConnection(cs);
                await c.OpenAsync();
                await new NpgsqlCommand("select 1", c).ExecuteScalarAsync();
                return sw.Elapsed.TotalMilliseconds;
            }));
            return (wall.Elapsed.TotalMilliseconds, each);
        }

        await fx.SetLatencyAsync(Latency);
        try
        {
            var cold = await Burst();
            var warm = await Burst();
            Log($"{Requests} parallel requests (open, SELECT 1, close), {Latency} ms latency");
            Log($"cold pool: all done in {cold.wall:F0} ms; per request median {Median(cold.each):F0} ms, max {cold.each.Max():F0} ms");
            Log($"warm pool: all done in {warm.wall:F0} ms; per request median {Median(warm.each):F0} ms, max {warm.each.Max():F0} ms");
            Assert.True(Median(cold.each) > 2 * Median(warm.each), "a request on a cold pool should cost more than twice a request on a warm pool");
        }
        finally
        {
            await fx.SetLatencyAsync(0);
        }
    }

    // Timeout (15 s by default) covers the whole connection open, which is several round trips. Command Timeout covers one
    // command, which is one. So on a slow link queries on pooled connections can keep working while no new connection opens.
    [Fact]
    public async Task Slow_link_queries_still_work_but_new_connections_time_out()
    {
        const int SlowLatency = 700;
        await fx.SetLatencyAsync(0);
        var cs = fx.ProxiedConnectionString + ";Application Name=slowlink-" + Guid.NewGuid().ToString("N") + ";Timeout=2;Command Timeout=30";

        await using var held = new NpgsqlConnection(cs);
        await held.OpenAsync();                                   // one warm physical connection, opened before the link got slow
        await new NpgsqlCommand("select 1", held).ExecuteScalarAsync();

        await fx.SetLatencyAsync(SlowLatency);
        try
        {
            var sw = Stopwatch.StartNew();
            await new NpgsqlCommand("select 1", held).ExecuteScalarAsync();
            var queryMs = sw.Elapsed.TotalMilliseconds;
            Log($"{SlowLatency} ms latency, Timeout=2, Command Timeout=30");
            Log($"SELECT 1 on the existing connection: ok in {queryMs:F0} ms");

            // The pool has no idle connection (the only one is in use), so this opens a new physical connection.
            sw.Restart();
            Exception? openError = null;
            try
            {
                await using var second = new NpgsqlConnection(cs);
                await second.OpenAsync();
            }
            catch (Exception e) { openError = e; }
            Log($"opening a second connection: {(openError is null ? "ok" : $"{openError.GetType().Name}: {openError.Message} / {openError.InnerException?.GetType().Name}")} after {sw.Elapsed.TotalMilliseconds:F0} ms");

            sw.Restart();
            Exception? defaultError = null;
            try
            {
                await using var third = new NpgsqlConnection(cs.Replace("Timeout=2;", "Timeout=15;"));
                await third.OpenAsync();
            }
            catch (Exception e) { defaultError = e; }
            Log($"the same open with Timeout=15 (the default): {(defaultError is null ? "ok" : defaultError.GetType().Name)} after {sw.Elapsed.TotalMilliseconds:F0} ms");

            Assert.NotNull(openError);
            Assert.Null(defaultError);
        }
        finally
        {
            await fx.SetLatencyAsync(0);
        }
    }

    async Task<double> Measure(Scenario s)
    {
        var sw = new Stopwatch();
        await s.Run(sw);
        sw.Stop();
        return sw.Elapsed.TotalMilliseconds;
    }

    async Task<double[]> Repeat(Scenario s, int runs)
    {
        var r = new double[runs];
        for (var i = 0; i < runs; i++) r[i] = await Measure(s);
        return r;
    }

    static double Median(double[] xs)
    {
        var s = xs.Order().ToArray();
        return s.Length % 2 == 1 ? s[s.Length / 2] : (s[s.Length / 2 - 1] + s[s.Length / 2]) / 2;
    }
}
