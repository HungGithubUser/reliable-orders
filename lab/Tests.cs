using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

public abstract class Pg(string image) : IAsyncLifetime
{
    public PostgreSqlContainer C = new PostgreSqlBuilder().WithImage(image).Build();
    public string Name => image.Replace("postgres:", "pg");
    public Task InitializeAsync() => C.StartAsync();
    public Task DisposeAsync() => C.DisposeAsync().AsTask();
}
public class Pg14Fx() : Pg("postgres:14");
public class Pg18Fx() : Pg("postgres:18");
public class Pg14Tests(Pg14Fx f, ITestOutputHelper o) : PaymentSql(f, o), IClassFixture<Pg14Fx>;
public class Pg18Tests(Pg18Fx f, ITestOutputHelper o) : PaymentSql(f, o), IClassFixture<Pg18Fx>;

// Real = money that really came in (or went out). A redundant copy or a failed attempt is not real.
public record Row(string? Ref, long Amount, bool Real = true, string Provider = "a", string Currency = "EUR",
    bool Success = true, string Kind = "payment", string? Capture = null, int Order = 1, string Delivery = "x");
// Now = total the app shows, Truth = total it should show.
public record Case(string Name, Row[] Rows, long Now, long Truth, string Index = "event_id", bool HasFailed = false, long Now2 = 0, long Truth2 = 0, string? Ignore = null);

public abstract class PaymentSql(Pg pg, ITestOutputHelper o)
{
    static string Sql(string n) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "sql", n + ".sql"));
    static int seq;

    static readonly Row P = new("evt_1", 5000);
    static readonly Row Copy = P with { Real = false };
    static readonly Row Failed = P with { Real = false, Success = false };

    static readonly Case[] Cases =
    [
        new("2 copies", [P, Copy], 10000, 5000),
        new("3 copies", [P, Copy, Copy], 15000, 5000),
        new("failed, then success", [Failed, P], 5000, 5000, "event_id) WHERE (success", true),
        new("failed, success, copy of success", [Failed, P, Copy], 10000, 5000, "event_id) WHERE (success", true),
        new("failed twice, then success", [Failed, Failed, P], 5000, 5000, "event_id) WHERE (success", true),
        new("two real payments, same amount, own references", [P, P with { Ref = "evt_2" }], 10000, 10000),
        new("part payments, own references, one copied", [P with { Amount = 2500 }, P with { Ref = "evt_2", Amount = 2500 }, P with { Ref = "evt_2", Amount = 2500, Real = false }], 7500, 5000),
        new("part payments share a reference, capture id differs", [P with { Amount = 2500, Capture = "c1" }, P with { Amount = 2500, Capture = "c2" }], 5000, 5000, "event_id, capture_id"),
        new("part payments share a reference, no column differs", [P with { Amount = 2500 }, P with { Amount = 2500 }], 5000, 5000, "none"),
        new("copy, then refund with own reference", [P, Copy, new("evt_9", -5000, Kind: "refund")], 5000, 0),
        new("refund, same reference, negative amount", [P, P with { Amount = -5000, Kind = "refund" }], 0, 0, "event_id, kind"),
        new("refund, same reference, positive amount", [P, P with { Kind = "refund" }], 0, 0, "event_id, kind"),
        new("copy, refund not stored as a row", [P, Copy], 5000, 0),
        new("no reference (NULL), two real payments", [P with { Ref = null }, P with { Ref = null }], 10000, 10000),
        new("empty reference, two real payments", [P with { Ref = "" }, P with { Ref = "" }], 10000, 10000, "none"),
        new("same reference, other currency", [P, P with { Currency = "USD" }], 10000, 10000, "event_id, currency"),
        new("copies with other case and spaces", [P, Copy with { Ref = "EVT_1" }, Copy with { Ref = " evt_1 " }], 15000, 5000),
        new("two real payments, references differ in case", [P, P with { Ref = "EVT_1" }], 10000, 10000),
        new("two providers, same reference, same order", [P, P with { Provider = "b" }], 10000, 10000, "provider, event_id"),
        new("two providers, same reference, two orders", [P, P with { Provider = "b", Order = 2 }], 5000, 5000, "provider, event_id", false, 5000, 5000),
        new("one event pays two orders", [P, P with { Order = 2 }], 5000, 5000, "event_id, order_id", false, 5000, 5000),
        new("copy with another delivery number", [P, Copy with { Delivery = "y" }], 10000, 5000, Ignore: "delivery"),
        new("part payments share a reference, no column differs, one more true copy", [P with { Amount = 2500 }, P with { Amount = 2500 }, P with { Ref = "evt_2", Amount = 2500 }, P with { Ref = "evt_2", Amount = 2500, Real = false }], 10000, 7500, "none"),
        new("copy, total already corrected by hand", [P, Copy], 5000, 5000),
    ];

    async Task<(NpgsqlDataSource, string)> NewDb()
    {
        var db = "d" + Interlocked.Increment(ref seq);
        await using (var a = new NpgsqlConnection(pg.C.GetConnectionString())) { await a.OpenAsync(); await Exec(a, $"CREATE DATABASE {db}"); }
        var cs = new NpgsqlConnectionStringBuilder(pg.C.GetConnectionString()) { Database = db, MaxPoolSize = 30, CommandTimeout = 600 }.ToString();
        var ds = NpgsqlDataSource.Create(cs);
        await Exec(ds, """
            CREATE TABLE orders (id bigserial PRIMARY KEY, total_cents bigint NOT NULL, amount_paid_cents bigint NOT NULL DEFAULT 0, updated_at timestamp NOT NULL DEFAULT now());
            CREATE TABLE payment_events (id bigserial PRIMARY KEY, event_id text, order_id bigint NOT NULL REFERENCES orders, amount_cents bigint NOT NULL,
              provider text NOT NULL DEFAULT 'a', currency text NOT NULL DEFAULT 'EUR', success boolean NOT NULL DEFAULT true, kind text NOT NULL DEFAULT 'payment', capture_id text, delivery text,
              created_at timestamp NOT NULL DEFAULT clock_timestamp(), updated_at timestamp NOT NULL DEFAULT clock_timestamp());
            CREATE INDEX index_payment_events_on_event_id ON payment_events (event_id);
            CREATE INDEX ON payment_events (order_id);
            """);
        return (ds, cs);
    }
    static async Task<int> Exec(NpgsqlDataSource ds, string s) { await using var c = await ds.OpenConnectionAsync(); return await Exec(c, s); }
    static async Task<int> Exec(NpgsqlConnection c, string s) { await using var k = new NpgsqlCommand(s, c) { CommandTimeout = 600 }; return await k.ExecuteNonQueryAsync(); }
    static async Task<T> One<T>(NpgsqlDataSource ds, string s) { await using var k = ds.CreateCommand(s); k.CommandTimeout = 600; return (T)(await k.ExecuteScalarAsync())!; }
    static async Task<List<long[]>> Read(NpgsqlDataSource ds, string s)
    {
        await using var k = ds.CreateCommand(s); k.CommandTimeout = 600; await using var r = await k.ExecuteReaderAsync();
        var l = new List<long[]>();
        while (await r.ReadAsync()) l.Add(Enumerable.Range(0, r.FieldCount).Select(i => Convert.ToInt64(r.GetValue(i))).ToArray());
        return l;
    }
    static async Task Repair(NpgsqlDataSource ds)
    {
        await using var c = await ds.OpenConnectionAsync();
        await Exec(c, Sql("repair")); await Exec(c, "COMMIT;");
    }
    static async Task<long> Insert(NpgsqlDataSource ds, Row r, string tail = "")
    {
        await using var k = ds.CreateCommand($"INSERT INTO payment_events (event_id, order_id, amount_cents, provider, currency, success, kind, capture_id, delivery) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) {tail} RETURNING id");
        foreach (var v in new object?[] { r.Ref, (long)r.Order, r.Amount, r.Provider, r.Currency, r.Success, r.Kind, r.Capture, r.Delivery }) k.Parameters.AddWithValue(v ?? DBNull.Value);
        return (long?)await k.ExecuteScalarAsync() ?? 0;
    }
    static async Task<string> Build(NpgsqlDataSource ds, string cols)
    {
        try { await Exec(ds, $"CREATE UNIQUE INDEX CONCURRENTLY uq ON payment_events ({cols})"); return "built"; }
        catch (PostgresException e) when (e.SqlState == "23505") { await Exec(ds, "DROP INDEX CONCURRENTLY uq"); return "refused"; }
    }

    // reader: "runs on" = does every step without looking. "by the text" = acts on the check and the dashboard as the article says.
    async Task<(int lost, bool totals, string line)> RunCase(Case c, string variant, bool byText)
    {
        var (ds, _) = await NewDb();
        await using var _ds = ds;
        await Exec(ds, $"INSERT INTO orders (total_cents, amount_paid_cents) VALUES (5000, {c.Now}), (5000, {c.Now2})");
        var ids = new List<(long id, Row r)>();
        foreach (var r in c.Rows) ids.Add((await Insert(ds, r), r));
        var groups = (await One<long>(ds, $"SELECT count(*) FROM ({Sql("query").Trim().TrimEnd(';')}) q"));

        var list = Sql(variant == "printed" ? "list" : "list_new");
        var check = Sql("check");
        if (variant == "new" && c.HasFailed)
        {
            list = list.Replace("WHERE trim(copy.event_id) <> ''", "WHERE copy.success AND trim(copy.event_id) <> ''");
            check = check.Replace("WHERE id NOT IN", "WHERE success AND id NOT IN");
            Assert.Contains("copy.success", list); Assert.Contains("WHERE success AND", check);
        }
        if (variant == "new" && byText && c.Ignore != null)
        {
            // the article: name the harmless column in both lines
            Assert.Equal(3, list.Split("{id,created_at,updated_at}").Length);
            list = list.Replace("{id,created_at,updated_at}", "{id,created_at,updated_at," + c.Ignore + "}");
        }
        await Exec(ds, list);
        var listed = (await Read(ds, "SELECT payment_event_id FROM extra_credits")).Select(x => x[0]).ToHashSet();
        var listedReal = ids.Count(x => x.r.Real && listed.Contains(x.id));
        var checks = await Read(ds, check);
        var warns = checks.Any(x => x[3] != x[4]);
        long Truth(long order) => order == 1 ? c.Truth : c.Truth2;
        if (byText && variant == "new")
        {
            // the article: a real payment in the list goes out of the list, then look at the check again
            foreach (var x in ids.Where(i => i.r.Real && listed.Contains(i.id))) await Exec(ds, $"DELETE FROM extra_credits WHERE payment_event_id = {x.id};");
            checks = await Read(ds, check);
        }
        if (byText)
            foreach (var x in checks)
            {
                if (x[3] != Truth(x[0])) await Exec(ds, Sql("keepout").Replace("123", x[0].ToString()));
            }
        await Repair(ds);
        var left = (await Read(ds, "SELECT id FROM payment_events")).Select(x => x[0]).ToHashSet();
        var lost = ids.Count(x => x.r.Real && !left.Contains(x.id));
        var extraLeft = ids.Count(x => !x.r.Real && x.r.Success && left.Contains(x.id));
        var totals = await Read(ds, "SELECT id, amount_paid_cents FROM orders ORDER BY id");
        var ok = totals.All(t => t[1] == Truth(t[0]));
        // the repair a second time
        await Repair(ds);
        var again = await Read(ds, "SELECT id, amount_paid_cents FROM orders ORDER BY id");
        Assert.Equal(totals.Select(t => t[1]), again.Select(t => t[1]));
        Assert.Equal(left.Count, (int)await One<long>(ds, "SELECT count(*) FROM payment_events"));

        async Task<string> Next(string cols)
        {
            if (cols == "none") return "-";
            var b = await Build(ds, cols);
            if (b == "refused") return "build refused";
            // the same kind of payments again, new reference: does the index refuse a real one?
            var refused = 0; var parts = cols.Split(") WHERE (");
            var conflict = $"ON CONFLICT ({parts[0]}){(parts.Length > 1 ? " WHERE " + parts[1] : "")} DO NOTHING";
            foreach (var r in c.Rows)
                if (await Insert(ds, r with { Ref = string.IsNullOrEmpty(r.Ref) ? r.Ref : r.Ref.Replace("1", "7").Replace("2", "8").Replace("9", "6") }, conflict) == 0 && r.Real) refused++;
            await Exec(ds, "DROP INDEX uq");
            return refused == 0 ? "accepts all" : $"REFUSES {refused} real";
        }
        var one = await Next("event_id"); var right = c.Index == "event_id" ? one : await Next(c.Index);
        return (lost, ok, $"query shows {groups}|listed {listed.Count}, real {listedReal}|check warns {(warns ? "yes" : "no")}|real rows lost {lost}|copies left {extraLeft}|total {totals[0][1]} should be {c.Truth} {(ok ? "right" : "WRONG")}|index event_id: {one}|index {c.Index.Replace(") WHERE (", " where ")}: {right}");
    }

    [Fact]
    public async Task Cases_all()
    {
        var bad = new List<string>();
        foreach (var variant in new[] { "printed", "new" })
            foreach (var byText in new[] { false, true })
                foreach (var c in Cases)
                {
                    var (lost, _, line) = await RunCase(c, variant, byText);
                    o.WriteLine($"RESULT|{pg.Name}|{variant}|{(byText ? "by the text" : "runs on")}|{c.Name}|{line}");
                    if (variant == "new" && byText && lost > 0) bad.Add(c.Name);
                }
        Assert.Empty(bad);
    }

    [Theory, InlineData("list"), InlineData("list_new")]
    public async Task Busy_writers(string list)
    {
        var (ds, _) = await NewDb(); await using var _ds = ds;
        await Exec(ds, "INSERT INTO orders (total_cents) SELECT 5000 FROM generate_series(1, 40)");
        var paid = new ConcurrentDictionary<string, (long order, long cents)>();
        var errors = new ConcurrentBag<string>(); var copies = true; var stop = false; var n = 0; var refusedCopies = 0;
        // The old handler: insert the row, add to the total, one transaction.
        async Task Credit(string id, long order, long cents, bool isCopy)
        {
            await using var c = await ds.OpenConnectionAsync(); await using var t = await c.BeginTransactionAsync();
            try
            {
                await Exec(c, $"INSERT INTO payment_events (event_id, order_id, amount_cents) VALUES ('{id}', {order}, {cents})");
                await Exec(c, $"UPDATE orders SET amount_paid_cents = amount_paid_cents + {cents}, updated_at = now() WHERE id = {order}");
                await t.CommitAsync();
            }
            catch (PostgresException e) when (isCopy && e.SqlState == "23505") { Interlocked.Increment(ref refusedCopies); }
            catch (Exception e) { errors.Add(e.Message); }
        }
        var writers = Enumerable.Range(0, 6).Select(w => Task.Run(async () =>
        {
            var r = new Random(w);
            while (!Volatile.Read(ref stop))
            {
                var i = Interlocked.Increment(ref n); var id = "evt_" + i; long order = r.Next(1, 41), cents = r.Next(1, 4) * 1000;
                paid[id] = (order, cents);
                await Credit(id, order, cents, false);
                if (Volatile.Read(ref copies) && r.Next(10) == 0) await Credit(id, order, cents, true);
            }
        })).ToArray();
        await Task.Delay(3000);
        var rounds = 0; string built; var repaired = 0L;
        do
        {
            if (++rounds > 1) await Exec(ds, $"ALTER TABLE extra_credits RENAME TO extra_credits_{rounds}");
            await Exec(ds, Sql(list)); await Read(ds, Sql("check"));
            repaired += await One<long>(ds, "SELECT count(*) FROM extra_credits");
            await Task.Delay(500);
            await Repair(ds);
            if (rounds == 3) Volatile.Write(ref copies, false); // after three rounds under fire, new copies stop
            built = await Build(ds, "event_id");
        } while (built != "built" && rounds < 10);
        Volatile.Write(ref copies, true);
        await Task.Delay(2000); Volatile.Write(ref stop, true); await Task.WhenAll(writers);

        var rows = await One<long>(ds, "SELECT count(*) FROM payment_events"); var ids = await One<long>(ds, "SELECT count(DISTINCT event_id) FROM payment_events");
        var want = paid.Values.GroupBy(x => x.order).ToDictionary(g => g.Key, g => g.Sum(x => x.cents));
        var wrong = (await Read(ds, "SELECT id, amount_paid_cents FROM orders")).Count(x => x[1] != want.GetValueOrDefault(x[0]));
        o.WriteLine($"RESULT|{pg.Name}|{list}|busy writers|real payments {paid.Count}, rows {rows}, distinct {ids}|copies repaired {repaired}, rounds {rounds}, copies refused by the index {refusedCopies}|orders wrong {wrong}|errors {errors.Count} {errors.FirstOrDefault()}");
        Assert.Empty(errors); Assert.Equal(paid.Count, rows); Assert.Equal(paid.Count, ids); Assert.Equal(0, wrong); Assert.Equal("built", built);
    }

    [Theory, InlineData("list"), InlineData("list_new")]
    public async Task Interrupted_and_twice(string list)
    {
        var (ds, cs) = await NewDb(); await using var _ds = ds;
        await Exec(ds, """
            INSERT INTO orders (total_cents, amount_paid_cents) SELECT 5000, 10000 FROM generate_series(1, 100);
            INSERT INTO payment_events (event_id, order_id, amount_cents) SELECT 'evt_' || o, o, 5000 FROM generate_series(1, 100) o, generate_series(1, 2);
            """);
        async Task<string> State() => $"{await One<long>(ds, "SELECT count(*) FROM payment_events")} rows, {await One<decimal>(ds, "SELECT sum(amount_paid_cents) FROM orders")}";
        await Exec(ds, Sql(list));
        var before = await State();
        // cut after the statement, before COMMIT
        var c = new NpgsqlConnection(cs + ";Pooling=false"); await c.OpenAsync();
        await Exec(c, Sql("repair"));
        await Exec(ds, $"SELECT pg_terminate_backend({c.ProcessID})");
        try { await Exec(c, "COMMIT;"); Assert.Fail("commit after cut"); } catch (NpgsqlException) { }
        await c.DisposeAsync(); await Task.Delay(500);
        var cut = await State();
        // two people run it at the same moment
        await Task.WhenAll(Repair(ds), Repair(ds));
        var both = await State();
        // the whole repair again, from step 1
        await Exec(ds, "ALTER TABLE extra_credits RENAME TO extra_credits_1"); await Exec(ds, Sql(list)); await Repair(ds);
        var again = await State();
        o.WriteLine($"RESULT|{pg.Name}|{list}|cut before COMMIT: {before} -> {cut}|two at once: {both}|again from step 1: {again}");
        Assert.Equal(before, cut); Assert.Equal("100 rows, 500000", both); Assert.Equal(both, again);
    }

    [Theory, InlineData("list"), InlineData("list_new")]
    public async Task Million_rows(string list)
    {
        var (ds, cs) = await NewDb(); await using var _ds = ds;
        await Exec(ds, """
            INSERT INTO orders (total_cents) SELECT 5000 FROM generate_series(1, 200000);
            INSERT INTO payment_events (event_id, order_id, amount_cents) SELECT 'evt_' || i, i % 200000 + 1, 1000 FROM generate_series(1, 990000) i;
            INSERT INTO payment_events (event_id, order_id, amount_cents) SELECT 'evt_' || i * 7, i * 7 % 200000 + 1, 1000 FROM generate_series(1, 10000) i;
            UPDATE orders SET amount_paid_cents = s FROM (SELECT order_id, sum(amount_cents) s FROM payment_events GROUP BY 1) x WHERE order_id = orders.id;
            """);
        await Exec(ds, "VACUUM ANALYZE");
        var stop = false; long worst = 0; var written = 0; var errors = new ConcurrentBag<string>();
        var w = Task.Run(async () =>
        {
            await using var c = await ds.OpenConnectionAsync(); var i = 0;
            while (!Volatile.Read(ref stop))
            {
                var t = Stopwatch.StartNew(); i++;
                try { await Exec(c, $"BEGIN; INSERT INTO payment_events (event_id, order_id, amount_cents) VALUES ('new_{i}', {i % 200000 + 1}, 1000); UPDATE orders SET amount_paid_cents = amount_paid_cents + 1000 WHERE id = {i % 200000 + 1}; COMMIT;"); written++; }
                catch (Exception e) { errors.Add(e.Message); }
                if (t.ElapsedMilliseconds > Interlocked.Read(ref worst)) Interlocked.Exchange(ref worst, t.ElapsedMilliseconds);
            }
        });
        await Task.Delay(1000);
        async Task<string> Time(string name, Func<Task> f)
        {
            Interlocked.Exchange(ref worst, 0); var t = Stopwatch.StartNew(); await f(); var ms = t.ElapsedMilliseconds;
            var seen = Volatile.Read(ref written); while (Volatile.Read(ref written) < seen + 2 && errors.IsEmpty) await Task.Delay(1); // a payment that waited is counted too
            return $"{name} {ms} ms, longest payment {Interlocked.Read(ref worst)} ms";
        }
        var r = new List<string>
        {
            await Time("query", () => Exec(ds, Sql("query"))),
            await Time("list", () => Exec(ds, Sql(list))),
            await Time("check", () => Exec(ds, Sql("check"))),
            await Time("repair", () => Repair(ds)),
        };
        // index step cut halfway, then again
        var cc = new NpgsqlConnection(cs + ";Pooling=false"); await cc.OpenAsync();
        var half = Exec(cc, "CREATE UNIQUE INDEX CONCURRENTLY uq ON payment_events (event_id)");
        await Task.Delay(250); await Exec(ds, $"SELECT pg_terminate_backend({cc.ProcessID})");
        var cutIt = false; try { await half; } catch (NpgsqlException) { cutIt = true; }
        await Task.Delay(500);
        var invalid = await One<long>(ds, "SELECT count(*) FROM pg_index WHERE NOT indisvalid");
        await Exec(ds, "DROP INDEX CONCURRENTLY IF EXISTS uq");
        r.Add(await Time("index CONCURRENTLY", () => Exec(ds, "CREATE UNIQUE INDEX CONCURRENTLY uq ON payment_events (event_id)")));
        await Exec(ds, "DROP INDEX uq");
        r.Add(await Time("index without CONCURRENTLY", () => Exec(ds, "CREATE UNIQUE INDEX uq ON payment_events (event_id)")));
        Volatile.Write(ref stop, true); await w;
        var rows = await One<long>(ds, "SELECT count(*) FROM payment_events");
        var wrong = await One<long>(ds, "SELECT count(*) FROM orders LEFT JOIN (SELECT order_id, sum(amount_cents) s FROM payment_events GROUP BY 1) x ON order_id = orders.id WHERE amount_paid_cents <> coalesce(s, 0)");
        o.WriteLine($"RESULT|{pg.Name}|{list}|1 million|{string.Join("|", r)}|index build cut {cutIt}, invalid left {invalid}|rows {rows}, expected {990000 + written}, orders wrong {wrong}, errors {errors.Count}");
        Assert.Equal(990000 + written, rows); Assert.Equal(0, wrong); Assert.Empty(errors);
    }

    [Fact]
    public async Task Rails_partial_index()
    {
        var u = new NpgsqlConnectionStringBuilder(pg.C.GetConnectionString());
        var i = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in new[] { "run", "--rm", "--network", "host", "-e", $"DATABASE_URL=postgresql://{u.Username}:{u.Password}@127.0.0.1:{u.Port}/{u.Database}", "-v", $"{AppContext.BaseDirectory}:/s:ro", "ruby:3.4", "bash", "/s/rails_partial.sh" }) i.ArgumentList.Add(a);
        using var p = Process.Start(i)!; var e = p.StandardError.ReadToEndAsync(); var s = await p.StandardOutput.ReadToEndAsync(); await p.WaitForExitAsync();
        o.WriteLine(s + (p.ExitCode == 0 ? "" : await e));
        Assert.Contains("failed first=true success after=true copy=false rows=2", s);
    }
}
