using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.RegularExpressions;
using Npgsql;
using Xunit.Abstractions;

public abstract class Tests(Fx f, ITestOutputHelper o)
{
    static readonly Regex Planted = new("planted|zsofia|7391846205", RegexOptions.IgnoreCase);
    void Log(string s) => o.WriteLine($"@@ {f.V} {s}");
    async Task<NpgsqlConnection> Open(string app = "writer") { var c = new NpgsqlConnection(f.Cs + ";Application Name=" + app); await c.OpenAsync(); return c; }
    static async Task Do(NpgsqlConnection c, string sql) { await using var k = new NpgsqlCommand(sql, c) { CommandTimeout = 0 }; await k.ExecuteNonQueryAsync(); }

    [Fact]
    public async Task A_every_statement_every_role()
    {
        Log(f.Info); var bad = new List<string>();
        foreach (var (role, db) in new[] { ("postgres", "app"), ("monitor", "app"), ("limited", "app"), ("postgres", "noext"), ("monitor", "noext"), ("limited", "noext") })
            foreach (var q in Kit.Load())
            {
                var r = await f.C.Psql(q.Sql, role, db); var e = Kit.Err(r.Text);
                if (role == "monitor" && db == "app") o.WriteLine(r.Text);
                Log($"{role}/{db} {q.Name} {r.Ms} ms {(e == "" ? "ok " + Regex.Match(r.Text, @"\(\d+ rows?\)").Value : e)}");
                var expected = db == "noext" && q.Name is "Q4" or "Q5" && db == "noext" ? e.Contains("pg_stat_statements\" does not exist")
                    : role == "limited" && q.Name == "Q11" || db == "noext" && role == "monitor" && q.Name == "Q11" ? e.Contains("permission denied") : e == "";
                if (!expected) bad.Add($"{role}/{db} {q.Name}: {r.Text}");
            }
        // the whole file at once, as someone will do
        var all = await f.C.Psql(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "queries.sql")), "monitor"); Log($"whole file: exit {all.Exit}, {all.Ms} ms, errors '{Kit.Err(all.Text)}'");
        Assert.True(bad.Count == 0, string.Join("\n", bad));
    }

    [Fact]
    public async Task B_without_preload()
    {
        await using var c = Kit.Pg(f.V, preload: false); await c.StartAsync(); await c.Psql(Fx.Schema + "CREATE EXTENSION pg_stat_statements;");
        foreach (var q in Kit.Load())
        {
            var e = Kit.Err((await c.Psql(q.Sql)).Text); Log($"nopreload {q.Name} {(e == "" ? "ok" : e)}");
            if (q.Name is "Q4" or "Q5") Assert.Contains("must be loaded", e); else Assert.Equal("", e);
        }
    }

    [Fact]
    public async Task C_answers_are_right()
    {
        async Task<string> Run(string n) => (await f.C.Psql(Kit.Load().Single(q => q.Name == n).Sql, "monitor")).Text;
        var q7 = await Run("Q7"); var q8 = await Run("Q8"); var q9 = await Run("Q9"); var q10 = await Run("Q10"); var q12 = await Run("Q12"); var q13 = await Run("Q13"); var q3 = await Run("Q3");
        o.WriteLine(q7 + q8 + q9 + q10 + q12 + q13 + q3);
        var old8 = (await f.C.Psql(Kit.Load("queries-old.sql").Single(q => q.Name == "Q8").Sql.Replace("AND i.indisvalid", ""), "monitor")).Text;
        Log($"broken twin in Q8 without the indisvalid line: {old8.Contains("ix_good_brokentwin")}, with it: {q8.Contains("ix_good_brokentwin")}; in Q10: {q10.Contains("ix_good_brokentwin")} and ux_broken {q10.Contains("ux_broken")}");
        Assert.Contains("ix_good_brokentwin", old8); Assert.DoesNotContain("brokentwin", q8); Assert.Contains("ix_dup_a", q8); Assert.Contains("brokentwin", q10); Assert.Contains("ux_broken", q10);
        Assert.Contains("orders_customer_id_fkey", q9);
        Log($"partitions: Q3 {q3.Contains("events_0")}, Q7 rows {Regex.Matches(q7, "events_\\d").Count}, Q8 has parent {Regex.IsMatch(q8, @"^ events +\|", RegexOptions.Multiline)}, Q9 rows {Regex.Matches(q9, "events").Count}, Q13 parent {Regex.IsMatch(q13, @"^ events +\|", RegexOptions.Multiline)}");
        var part = await f.C.One("SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent='ix_events_at'::regclass LIMIT 1"); var drop = await f.C.One($"DROP INDEX {part}"); Log("drop one partition's index: " + Kit.Err(drop)); Assert.Contains("requires it", drop);
        // the file's own limits must not be shown as the server's settings
        Assert.Matches(@"statement_timeout +\| 0 ", q12); Assert.Matches(@"lock_timeout +\| 0 ", q12);
    }

    [Fact]
    public async Task D_nothing_written_only_read_locks()
    {
        const string state = "SELECT string_agg(t,E'\\n' ORDER BY t) FROM (SELECT relname||n_tup_ins||' '||n_tup_upd||' '||n_tup_del AS t FROM pg_stat_user_tables UNION ALL SELECT 'c'||oid::text||relname||coalesce(relfilenode,0) FROM pg_class WHERE relnamespace='public'::regnamespace UNION ALL SELECT 's'||name||setting FROM pg_settings WHERE name NOT IN ('client_encoding') UNION ALL SELECT 'd'||count(*)||sum(hashtext(o::text)) FROM orders o UNION ALL SELECT 'r'||rolname FROM pg_roles) x";
        NpgsqlConnection.ClearAllPools(); await Task.Delay(3000); var before = await f.C.One(state); var modes = new SortedSet<string>(); var reset0 = await f.C.One("SELECT coalesce(max(stats_reset)::text,'none') FROM pg_stat_database");
        foreach (var q in Kit.Load())
        {
            var t = q.Sql.Replace("\nROLLBACK;", "\nSELECT 'LOCK '||mode||' '||locktype AS l FROM pg_locks WHERE pid=pg_backend_pid();\nSELECT 'RO '||current_setting('transaction_read_only');\nROLLBACK;\nSELECT 'AFTER '||current_setting('statement_timeout')||' '||current_setting('transaction_read_only');");
            var r = await f.C.Psql(t); Assert.Equal("", Kit.Err(r.Text));
            foreach (Match m in Regex.Matches(r.Text, @"LOCK \w+ \w+")) modes.Add(m.Value);
            Assert.Contains("RO on", r.Text); Assert.Contains("AFTER 0 off", r.Text);
        }
        var w = await f.C.Psql(Kit.Load()[0].Sql.Replace("\nROLLBACK;", "\nDELETE FROM orders WHERE id=1;\nROLLBACK;")); Log("a planted DELETE: " + Kit.Err(w.Text)); Assert.Contains("read-only transaction", w.Text);
        Log("locks: " + string.Join(", ", modes));
        Assert.All(modes, m => Assert.True(m is "LOCK AccessShareLock relation" or "LOCK ExclusiveLock virtualxid", m));
        var after = await f.C.One(state); Log("changed: " + string.Join(" ; ", after.Split('\n').Except(before.Split('\n')))); Assert.Equal(before, after); Assert.Equal(reset0, await f.C.One("SELECT coalesce(max(stats_reset)::text,'none') FROM pg_stat_database"));
    }

    [Fact]
    public async Task E_writers_do_not_wait()
    {
        async Task<List<double>> Load(int seconds, CancellationToken stop)
        {
            var ms = new ConcurrentBag<double>(); var end = Stopwatch.StartNew();
            await Task.WhenAll(Enumerable.Range(0, 8).Select(async w =>
            {
                await using var c = await Open(); var rnd = new Random(w);
                while (end.Elapsed.TotalSeconds < seconds)
                {
                    var s = Stopwatch.GetTimestamp(); var id = rnd.Next(1, 5000000);
                    await Do(c, $"UPDATE orders SET total_cents=total_cents+1 WHERE id={id}; INSERT INTO coupon_uses(customer_id,code) VALUES ({id},'x{id}'); UPDATE events SET note='y' WHERE id={id % 1200000} AND at=date '2026-01-01'+{id % 1200000 % 365}");
                    ms.Add(Stopwatch.GetElapsedTime(s).TotalMilliseconds);
                    await Task.Delay(5);
                }
            }));
            return ms.Order().ToList();
        }
        await using (var i = await Open()) await Do(i, "CREATE INDEX IF NOT EXISTS ix_ev_id ON events(id)");
        string D(List<double> l) => $"{l.Count} writes, median {l[l.Count / 2]:0.0} ms, p99 {l[(int)(l.Count * .99)]:0.0} ms, max {l[^1]:0} ms";
        await Load(5, default);
        var alone = await Load(20, default);
        using var cts = new CancellationTokenSource(); int blocked = 0, samples = 0, rounds = 0;
        var watch = Task.Run(async () =>
        {
            await using var c = await Open("watch");
            while (!cts.IsCancellationRequested)
            {
                await using var k = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity w CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) x(p) JOIN pg_stat_activity b ON b.pid=x.p WHERE b.application_name='psql'", c);
                blocked += (int)(long)(await k.ExecuteScalarAsync())!; samples++; await Task.Delay(50);
            }
        });
        var review = Task.Run(async () => { while (!cts.IsCancellationRequested) { foreach (var q in Kit.Load()) { var r = await f.C.Psql(q.Sql, "monitor"); Assert.Equal("", Kit.Err(r.Text)); } rounds++; } });
        var with = await Load(40, default); cts.Cancel(); await watch; await review;
        Log($"writers alone: {D(alone)}"); Log($"writers during {rounds} full rounds of the file: {D(with)}; {samples} samples, sessions blocked by the review: {blocked}");
        Assert.Equal(0, blocked); Assert.True(rounds > 0);
    }

    [Fact]
    public async Task F_limits_stop_it()
    {
        var qs = Kit.Load();
        var slow = await f.C.Psql(qs[0].Sql.Replace("\nROLLBACK;", "\nSELECT pg_sleep(90);\nROLLBACK;")); Log($"30s limit: stopped after {slow.Ms} ms: {Kit.Err(slow.Text)}");
        Assert.Contains("statement timeout", slow.Text); Assert.InRange(slow.Ms, 29000, 36000);
        var q11 = await f.C.Psql(qs.Single(q => q.Name == "Q11").Sql.Replace("'30s'", "'200ms'")); Log($"Q11 on 5 million rows with 200ms: {q11.Ms} ms: {Kit.Err(q11.Text)}"); Assert.Contains("statement timeout", q11.Text);
        Assert.Equal("0", await f.C.One("SELECT count(*) FROM pg_stat_activity WHERE application_name='psql' AND pid<>pg_backend_pid()"));
        // a migration holds the strongest lock
        await using (var m = await Open("migration"))
        {
            await Do(m, "BEGIN; LOCK TABLE orders, customers, coupon_uses, events IN ACCESS EXCLUSIVE MODE");
            foreach (var q in qs)
            {
                var r = await f.C.Psql(q.Sql); var e = Kit.Err(r.Text); Log($"under a migration lock {q.Name}: {r.Ms} ms {(e == "" ? "ok" : e)}");
                Assert.True(r.Ms < 6000, q.Name); if (e != "") Assert.Contains("lock timeout", e);
            }
            await Do(m, "ROLLBACK");
        }
        // Q11 is running, a migration queues behind it, a writer queues behind the migration
        var hold = f.C.Psql(qs.Single(q => q.Name == "Q11").Sql.Replace("\nROLLBACK;", "\nSELECT pg_sleep(5);\nROLLBACK;")); await Task.Delay(1500);
        await using var a = await Open("migration"); await using var w = await Open(); var sw = Stopwatch.StartNew();
        var alter = Do(a, "ALTER TABLE coupon_uses ADD COLUMN IF NOT EXISTS z int"); await Task.Delay(300); await Do(w, "INSERT INTO coupon_uses(customer_id,code) VALUES (1,'z')");
        Log($"Q11 held open + ALTER TABLE queued: a new write waited {sw.ElapsedMilliseconds - 300} ms"); await alter; await hold;
        await Do(a, "ALTER TABLE coupon_uses DROP COLUMN z");
    }

    [Fact]
    public async Task G_no_customer_data()
    {
        await f.C.One("SELECT pg_stat_statements_reset()");
        var run = await f.C.Psql("""
            EXPLAIN SELECT * FROM customers WHERE email = 'planted.zsofia@example.test';
            /* list */ EXPLAIN SELECT * FROM customers WHERE phone = '7391846205' AND id = 7391846205;
            EXPLAIN SELECT * FROM customers WHERE id = 7391846205;
            CREATE ROLE tmp_a LOGIN PASSWORD 'S3cretPlanted'; ALTER ROLE tmp_a PASSWORD 'planted7391846205'; /* x */ ALTER ROLE tmp_a PASSWORD 'planted2';
            DO $$ BEGIN PERFORM 1 FROM customers WHERE name = 'Zsofia Planted' LIMIT 1; END $$;
            DO $planted$ BEGIN PERFORM 1; END $planted$;
            COPY (SELECT id FROM customers WHERE email = 'planted.zsofia@example.test' LIMIT 1) TO STDOUT;
            BEGIN; DECLARE c CURSOR FOR SELECT * FROM customers WHERE name = E'O\'Zsofia Planted' AND id = 7391846205; ROLLBACK;
            CREATE TEMP TABLE t AS SELECT * FROM customers WHERE phone = '7391846205';
            PREPARE p AS SELECT * FROM customers WHERE id = 7391846205; EXECUTE p; DEALLOCATE p;
            CREATE SUBSCRIPTION tmp_s CONNECTION 'host=nowhere password=S3cretPlanted' PUBLICATION x WITH (connect=false);
            ALTER SUBSCRIPTION tmp_s SET (slot_name=NONE); DROP SUBSCRIPTION tmp_s;
            SET application_name = 'psql'; SELECT * FROM customers WHERE name = $a$Zsofia Planted$a$ LIMIT 1; SELECT 1 WHERE 'dir\' <> 'Zsofia Planted' LIMIT 7391846205;
            """);
        Assert.DoesNotContain("syntax", Kit.Err(run.Text)); Log("planting: " + (Kit.Err(run.Text) == "" ? "no errors" : Kit.Err(run.Text)));
        // open and blocked sessions whose query text holds values
        string[] held = ["UPDATE customers SET phone='7391846205' WHERE id=1 AND name='Zsofia Planted'", "SELECT 7391846205, * FROM customers WHERE name=$q$Zsofia Planted$q$ LIMIT 1", "SELECT 1 WHERE 'dir\\'<>'Zsofia Planted' AND 'a' <> 'planted'", "SELECT E'O\\'Zsofia Planted', '7391846205'", "SELECT 'it''s Zsofia Planted' AS \"x\""];
        var cons = new List<NpgsqlConnection>(); foreach (var h in held) { var c = await Open("web"); cons.Add(c); await Do(c, "BEGIN"); await Do(c, h); }
        var wait = new[] { "UPDATE customers SET name='Zsofia Planted' WHERE id=1", "DELETE FROM customers WHERE id=1 AND 7391846205>0 AND email='planted.zsofia@example.test'" }.Select(async s => { await using var c = await Open("web"); try { await Do(c, "SET statement_timeout='25s'; "); await Do(c, s); } catch (PostgresException) { } }).ToArray();
        await Task.Delay(1500);
        var raw = await f.C.One("SELECT string_agg(query,' ') FROM pg_stat_statements"); var rawA = await f.C.One("SELECT string_agg(query,' ') FROM pg_stat_activity");
        var stats = await f.C.One("SELECT string_agg(most_common_vals::text,' ') FROM pg_stats WHERE schemaname='public'");
        Log($"planted values present in pg_stat_statements {Planted.Matches(raw).Count}x, pg_stat_activity {Planted.Matches(rawA).Count}x, pg_stats {Planted.IsMatch(stats)}");
        Assert.True(Planted.IsMatch(raw) && Planted.IsMatch(rawA) && Planted.IsMatch(stats));
        var leaks = new List<string>();
        foreach (var (file, change) in new[] { ("queries-old.sql", 0), ("queries.sql", 0), ("queries.sql", 1) })
            foreach (var q in Kit.Load(file))
            {
                var s = q.Sql; if (change == 1) { if (!Regex.IsMatch(s, "LIMIT|left\\(")) continue; s = Regex.Replace(s, @"LIMIT \d+", "LIMIT 5000"); s = Regex.Replace(s, @"\n  AND coalesce\(query.*", ""); }
                var r = await f.C.Psql(s); Assert.Equal("", Kit.Err(r.Text));
                var hits = r.Text.Split('\n').Where(l => Planted.IsMatch(l)).ToList();
                if (q.Name is "Q1" or "Q4" or "Q6" && file == "queries.sql") o.WriteLine(r.Text);
                if (q.Name == "Q1") Assert.DoesNotContain("(0 rows)", r.Text);
                Log($"{file}{(change == 1 ? " without filter and limit" : "")} {q.Name}: {hits.Count} lines with planted values"); foreach (var h in hits.Take(4)) o.WriteLine("   LEAK " + h.Trim());
                if (file == "queries.sql" && hits.Count > 0) leaks.Add(q.Name + ": " + hits[0]);
            }
        // what a user without pg_read_all_stats sees while there are locks
        foreach (var n in new[] { "Q1", "Q2", "Q6" }) { var r = await f.C.Psql(Kit.Load().Single(q => q.Name == n).Sql, "limited"); Log($"limited {n} while blocked: {Regex.Match(r.Text, @"\(\d+ rows?\)").Value}"); o.WriteLine(r.Text); }
        foreach (var c in cons) await c.DisposeAsync(); await Task.WhenAll(wait); await f.C.One("DROP ROLE tmp_a");
        Assert.True(leaks.Count == 0, string.Join("\n", leaks));
    }

    [Fact]
    public async Task H_first_reply_commands()
    {
        const string line = "BEGIN; SET LOCAL statement_timeout = '60s'; EXPLAIN (ANALYZE, BUFFERS) SELECT pg_sleep(90); ROLLBACK;";
        var r = await f.C.Psql(line + "\nSELECT 'AFTER '||current_setting('statement_timeout')||' '||(now()=statement_timestamp());"); Log($"EXPLAIN line in psql: {r.Ms} ms {Kit.Err(r.Text)}; {Regex.Match(r.Text, "AFTER.*").Value}");
        Assert.Contains("statement timeout", r.Text); Assert.InRange(r.Ms, 59000, 66000); Assert.Contains("AFTER 0 true", r.Text);
        var sw = Stopwatch.StartNew(); var one = await f.C.One(line); Log($"EXPLAIN line sent as one string: {sw.ElapsedMilliseconds} ms {Kit.Err(one)}"); Assert.Contains("statement timeout", one); Assert.InRange(sw.ElapsedMilliseconds, 59000, 66000);
        var ok = await f.C.Psql(line.Replace("pg_sleep(90)", "count(*) FROM orders")); Assert.Contains("Execution Time", ok.Text); Log($"EXPLAIN line, count on 5 million rows: {Regex.Match(ok.Text, "Execution Time.*").Value}");

        await f.C.One("CREATE SUBSCRIPTION sub_s CONNECTION 'host=nowhere password=S3cretPlanted' PUBLICATION x WITH (connect=false)");
        const string dump = "pg_dump -U postgres --schema-only --no-owner --no-privileges --no-subscriptions --lock-wait-timeout=5s -d app -f /tmp/schema.sql";
        var without = await f.C.Sh(dump.Replace(" --no-subscriptions", "") + "; grep -c S3cretPlanted /tmp/schema.sql"); var with = await f.C.Sh(dump + "; echo exit $?; grep -c S3cretPlanted /tmp/schema.sql; grep -ciE 'planted|zsofia|COPY |INSERT' /tmp/schema.sql; grep -nE 'transaction_timeout|restrict' /tmp/schema.sql");
        Log($"password lines without the flag: {without.Stdout.Trim()}; with it (exit, passwords, planted): {with.Stdout.Trim().Replace('\n', ' ')}");
        Assert.StartsWith("1", without.Stdout); Assert.StartsWith("exit 0\n0\n", with.Stdout);
        await f.C.One("ALTER SUBSCRIPTION sub_s SET (slot_name=NONE)"); await f.C.One("DROP SUBSCRIPTION sub_s");
        await using var m = await Open("migration"); await Do(m, "BEGIN; LOCK TABLE orders IN ACCESS EXCLUSIVE MODE");
        sw.Restart(); var d = await f.C.Sh("timeout 40 " + dump + "; echo exit $?"); Log($"pg_dump behind a migration: {sw.ElapsedMilliseconds} ms {d.Stdout.Trim().Replace('\n', ' ')}"); await Do(m, "ROLLBACK");
        Assert.InRange(sw.ElapsedMilliseconds, 4500, 12000); Assert.Contains("exit 1", d.Stdout);
    }

    [Fact]
    public async Task I_set_statement_timeout_zero()
    {
        await f.C.One("GRANT ALL ON SCHEMA public TO appuser"); await f.C.One("ALTER TABLE coupon_uses OWNER TO appuser"); await f.C.One("ALTER ROLE appuser SET statement_timeout='1s'");
        var fail = await f.C.Psql("CREATE INDEX CONCURRENTLY ix_role ON coupon_uses(code, customer_id);", "appuser"); var inv = await f.C.One("SELECT count(*) FROM pg_index WHERE indexrelid='ix_role'::regclass AND NOT indisvalid");
        Log($"role limit 1s: {fail.Ms} ms {Kit.Err(fail.Text)}, invalid left {inv}"); Assert.Equal("1", inv);
        var ok = await f.C.Psql("SET statement_timeout = 0;\nDROP INDEX CONCURRENTLY ix_role;\nCREATE INDEX CONCURRENTLY ix_role ON coupon_uses(code, customer_id);", "appuser"); var val = await f.C.One("SELECT count(*) FROM pg_index WHERE indexrelid='ix_role'::regclass AND indisvalid");
        Log($"after SET statement_timeout = 0: {ok.Ms} ms errors '{Kit.Err(ok.Text)}', valid {val}"); Assert.Equal("1", val); Assert.True(ok.Ms > 1000);
        await f.C.One("DROP INDEX ix_role"); await f.C.One("ALTER TABLE coupon_uses OWNER TO postgres");
    }
}
