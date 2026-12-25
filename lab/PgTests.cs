using System.Diagnostics;
using DotNet.Testcontainers.Builders;
using Npgsql;
using Xunit;
using Xunit.Abstractions;
public class PgTests(ITestOutputHelper o) : Base(o), IAsyncLifetime
{
    string cs = "";
    public async Task InitializeAsync()
    {
        C = new ContainerBuilder().WithImage("postgres:19-alpine").WithEnvironment("POSTGRES_PASSWORD", "postgres").WithPortBinding(5432, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilCommandIsCompleted("pg_isready", "-h", "127.0.0.1", "-U", "postgres")).Build();
        await C.StartAsync();
        cs = $"Host=localhost;Port={C.GetMappedPublicPort(5432)};Username=postgres;Password=postgres;Pooling=false;Command Timeout=120";
    }
    public async Task DisposeAsync() => await C.DisposeAsync();
    async Task<NpgsqlConnection> Open() { var c = new NpgsqlConnection(cs); await c.OpenAsync(); return c; }
    static async Task<int> X(NpgsqlConnection c, string s) { await using var k = new NpgsqlCommand(s, c); return await k.ExecuteNonQueryAsync(); }
    static async Task<string> Q(NpgsqlConnection c, string s)
    {
        await using var k = new NpgsqlCommand(s, c); await using var r = await k.ExecuteReaderAsync(); var l = new List<string>();
        while (await r.ReadAsync()) l.Add(string.Join("/", Enumerable.Range(0, r.FieldCount).Select(i => r.IsDBNull(i) ? "null" : r.GetValue(i).ToString())));
        return string.Join(" ", l);
    }
    const string Printed = "alter table outbox add column tx xid8 not null default pg_current_xact_id();";
    const string Fixed = "alter table outbox add column tx xid8 not null default '0', alter column tx set default pg_current_xact_id();";

    [Theory]
    [InlineData("printed", false)] [InlineData("fixed", false)] [InlineData("printed", true)] [InlineData("fixed", true)]
    public async Task F_Watermark(string kind, bool big)
    {
        await using var c = await Open(); await using var w = await Open();
        await X(c, "create table orders (id int); create table outbox (id bigint generated always as identity primary key, type text not null, payload text not null, created_at timestamptz not null default now())");
        await X(c, $"insert into outbox (type, payload) select 'old', repeat('x', 200) from generate_series(1, {(big ? 1000000 : 5)})");
        var last = long.Parse(await Q(c, "select max(id) from outbox"));   // the old relay has published up to here, and is stopped
        // a business transaction has written its order, but not yet its outbox row
        await X(w, "begin; insert into orders values (1);"); var wx = await Q(w, "select pg_current_xact_id()");
        var node = await Q(c, "select pg_relation_filenode('outbox')"); var sw = Stopwatch.StartNew();
        await X(c, kind == "printed" ? Printed : Fixed); var ms = sw.ElapsedMilliseconds;
        await using var ic = await Open(); var isw = Stopwatch.StartNew(); long ims = 0;
        var index = Task.Run(async () => { await X(ic, big ? "create index concurrently on outbox (tx, id)" : "create index on outbox (tx, id)"); ims = isw.ElapsedMilliseconds; });
        if (!big) await index;
        var first = await Q(c, "select distinct tx from outbox");
        Log($"RESULT {kind} big={big}: alter {ms} ms, rewritten={node != await Q(c, "select pg_relation_filenode('outbox')")}, old rows have tx {first}, open transaction is {wx}");
        await X(w, "insert into outbox (type, payload) values ('straddles the alter', 'x')");
        await using var n = await Open(); await X(n, "insert into outbox (type, payload) values ('new', 'x')");
        string wt = first; long wi = last; var got = new List<string>();
        async Task Poll()
        {
            for (; ; )
            {
                var r = await Q(n, $"select tx, id, type from outbox where (tx, id) > ('{wt}'::xid8, {wi}) and tx < pg_snapshot_xmin(pg_current_snapshot()) order by tx, id limit 100");
                if (r == "") return;
                foreach (var e in await Rows(n, wt, wi)) { got.Add(e.type); wt = e.tx; wi = e.id; }
            }
        }
        await Poll(); await X(w, "commit"); await Poll();
        await index; await X(n, "insert into outbox (type, payload) values ('newer', 'x')"); await Poll();
        Log($"RESULT {kind} big={big}: index built in {ims} ms, valid={await Q(n, "select bool_and(indisvalid) from pg_index where indrelid = 'outbox'::regclass")}");
        Log($"RESULT {kind} big={big}: published [{string.Join(", ", got)}] LOST={!got.Contains("straddles the alter")} old again={got.Count(g => g == "old")}"); Assert.Equal(kind == "fixed", got.Contains("straddles the alter")); Assert.DoesNotContain("old", got); Assert.Contains("new", got); Assert.Contains("newer", got);
        try { await X(n, kind == "printed" ? Printed : Fixed); Log("RESULT second run: no error"); } catch (PostgresException e) { Log("RESULT second run: " + e.SqlState + " " + e.MessageText); }
    }
    static async Task<List<(string tx, long id, string type)>> Rows(NpgsqlConnection c, string wt, long wi)
    {
        await using var k = new NpgsqlCommand($"select tx::text, id, type, payload from outbox where (tx, id) > ('{wt}'::xid8, {wi}) and tx < pg_snapshot_xmin(pg_current_snapshot()) order by tx, id limit 100", c);
        await using var r = await k.ExecuteReaderAsync(); var l = new List<(string, long, string)>();
        while (await r.ReadAsync()) l.Add((r.GetString(0), r.GetInt64(1), r.GetString(2)));
        return l;
    }

    const string Upsert = "insert into order_summaries (order_id, status, version) values ({0}, '{1}', {2}) on conflict (order_id) do update set status = excluded.status, version = excluded.version where order_summaries.version < excluded.version";
    [Theory] [InlineData(200)] [InlineData(1000000)]
    public async Task H_VersionRepair(int rows)
    {
        await using var c = await Open();
        await X(c, $"create table order_summaries (order_id int primary key, status text, version int); insert into order_summaries select g, 'Placed', case when g % 10 = 0 then 5 end from generate_series(1, {rows}) g");
        using var stop = new CancellationTokenSource(); long worst = 0; var errors = 0; var writes = 0;
        var consumer = Task.Run(async () =>
        {   // events with rising versions while the repair runs, also for new orders
            await using var w = await Open(); var i = 0;
            while (!stop.IsCancellationRequested)
            {
                var s = Stopwatch.StartNew(); i++;
                try { await X(w, string.Format(Upsert, i % 100 + 1, "Paid", 10 + i)); await X(w, $"insert into order_summaries (order_id, status) values ({rows + i}, 'Placed')"); writes++; } catch (PostgresException e) { errors++; if (errors == 1) Log(e.MessageText); }
                worst = Math.Max(worst, s.ElapsedMilliseconds);
            }
        });
        await Task.Delay(500);
        var t = Stopwatch.StartNew();
        await X(c, "alter table order_summaries alter column version set default 0"); 
        // interrupted halfway: rolled back, then run again
        await X(c, "begin; update order_summaries set version = 0 where version is null; rollback");
        Log("RESULT null rows after the interrupted run: " + await Q(c, "select count(*) from order_summaries where version is null"));
        t.Restart(); var n1 = await X(c, "update order_summaries set version = 0 where version is null"); var up = t.ElapsedMilliseconds;
        Assert.True(n1 > 0); var n2 = await X(c, "update order_summaries set version = 0 where version is null");
        t.Restart(); await X(c, "alter table order_summaries alter column version set not null"); var nn = t.ElapsedMilliseconds;
        await Task.Delay(500); stop.Cancel(); await consumer;
        Log($"RESULT rows={rows}: first update {n1} rows {up} ms, second {n2} rows, set not null {nn} ms; consumer writes {writes}, errors {errors}, longest wait {worst} ms");
        Log("RESULT versions of 5 overwritten: " + await Q(c, "select count(*) from order_summaries where order_id % 10 = 0 and order_id > 100 and order_id <= " + rows + " and version <> 5"));
        Log("RESULT live orders not at their newest event: " + await Q(c, "select count(*) from order_summaries where order_id <= 100 and version = 0"));
    }
}
