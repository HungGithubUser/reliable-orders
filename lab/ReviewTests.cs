using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

public class Pg : IAsyncLifetime
{
    private readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
    public Task InitializeAsync() => _pg.StartAsync();
    public Task DisposeAsync() => _pg.DisposeAsync().AsTask();
    public async Task<string> NewDatabase()
    {
        var name = "t" + Guid.NewGuid().ToString("N");
        await using var c = new NpgsqlConnection(_pg.GetConnectionString()); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand($"create database {name}", c); await cmd.ExecuteNonQueryAsync();
        return new NpgsqlConnectionStringBuilder(_pg.GetConnectionString()) { Database = name, MaxPoolSize = 10 }.ToString();
    }
}

public class ReviewTests(ITestOutputHelper log, Pg pg) : IClassFixture<Pg>, IAsyncLifetime
{
    private string Cs = "";
    public async Task InitializeAsync() => Cs = await pg.NewDatabase();
    public Task DisposeAsync() { NpgsqlConnection.ClearAllPools(); return Task.CompletedTask; }

    private static IEnumerable<object[]> Five(params string[] cases) => from i in Enumerable.Range(1, 5) from c in cases select new object[] { c, i };
    public static IEnumerable<object[]> Others => Five("locks too", "atomic update", "loads and saves", "loads and saves, token");
    public static IEnumerable<object[]> Events => Five("in order", "late", "late, then replayed", "late, full state in every event", "late, waits for the missing version", "status only, late");
    public static IEnumerable<object[]> Relays => Five("leader 42, relay 42", "leader 42, relay 43", "leader stopped, relay 42");
    public static IEnumerable<object[]> Builds => Five("create index", "create index concurrently");
    public static IEnumerable<object[]> Runs => Enumerable.Range(1, 5).Select(i => new object[] { i });

    private async Task<int> Run(string sql) { await using var c = new NpgsqlConnection(Cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 120 }; return await cmd.ExecuteNonQueryAsync(); }
    private async Task<object?> Get(string sql) { await using var c = new NpgsqlConnection(Cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand(sql, c); return await cmd.ExecuteScalarAsync(); }
    private async Task<string> Code(string sql) { try { await Run(sql); return "ok"; } catch (PostgresException e) { return e.SqlState; } }

    // Prediction: 98, 98, 99 (one unit lost, no error), exception. Only the way the other handler changes the row differs.
    [Theory, MemberData(nameof(Others))]
    public async Task Locking_handler_next_to_another_handler(string other, int run)
    {
        await Run("create table \"Stock\"(\"Id\" int primary key, \"Quantity\" int not null); create table \"Token\"(\"Id\" int primary key, \"Quantity\" int not null); insert into \"Stock\" values (1,100); insert into \"Token\" values (1,100)");
        var token = other.EndsWith("token");
        var table = token ? "Token" : "Stock";

        await using var b = new Shop(Cs);
        await using var txB = await b.Database.BeginTransactionAsync();
        if (other == "locks too") (await b.Stock.FromSql($"""select * from "Stock" where "Id" = 1 for update""").ToListAsync()).Single().Quantity -= 1;
        else if (other == "atomic update") await b.Stock.Where(s => s.Id == 1).ExecuteUpdateAsync(u => u.SetProperty(s => s.Quantity, s => s.Quantity - 1));
        else if (token) (await b.Tokens.SingleAsync(s => s.Id == 1)).Quantity -= 1;
        else (await b.Stock.SingleAsync(s => s.Id == 1)).Quantity -= 1;

        var locking = Task.Run(async () =>
        {
            await using var a = new Shop(Cs);
            await using var txA = await a.Database.BeginTransactionAsync();
            if (token) (await a.Tokens.FromSql($"""select *, xmin from "Token" where "Id" = 1 for update""").ToListAsync()).Single().Quantity -= 1;
            else (await a.Stock.FromSql($"""select * from "Stock" where "Id" = 1 for update""").ToListAsync()).Single().Quantity -= 1;
            await a.SaveChangesAsync();
            await txA.CommitAsync();
        });
        await Task.WhenAny(locking, Task.Delay(700));
        var waited = !locking.IsCompleted;
        var error = await Record.ExceptionAsync(async () => { await b.SaveChangesAsync(); await txB.CommitAsync(); });
        if (error != null) await txB.RollbackAsync();
        await locking;
        var left = (int)(await Get($"select \"Quantity\" from \"{table}\""))!;
        log.WriteLine($"RESULT run {run} other handler {other}: locking handler waited {waited}, final {left}, error {error?.GetType().Name ?? "none"}");
        Assert.Equal(other.StartsWith("loads") ? 99 : 98, left);
        Assert.Equal(token, error is DbUpdateConcurrencyException);
    }

    // Prediction: only "late" and "late, then replayed" lose the new address; no error anywhere.
    // The write is the one of the article: set the columns of this event where version < the event's version.
    [Theory, MemberData(nameof(Events))]
    public async Task Version_check_and_a_late_event(string how, int run)
    {
        await Run("create table orders(id int primary key, status text not null, address text not null, version int not null); insert into orders values (1,'Placed','old',1)");
        string v2 = "address = 'new'", v3 = "status = 'Paid'";
        if (how.Contains("full state")) { v2 = "status = 'Placed', address = 'new'"; v3 = "status = 'Paid', address = 'new'"; }
        if (how.StartsWith("status only")) { v2 = "status = 'Paid'"; v3 = "status = 'Cancelled'"; }
        Task<int> Apply(int v) => Run($"update orders set {(v == 2 ? v2 : v3)}, version = {v} where id = 1 and version {(how.Contains("waits") ? $"= {v - 1}" : $"< {v}")}");
        var rows = new List<string>();
        var order = how == "in order" ? new[] { 2, 3 } : how.Contains("replayed") ? new[] { 3, 2, 2 } : how.Contains("waits") ? new[] { 3, 2, 3 } : new[] { 3, 2 };
        foreach (var v in order) rows.Add($"v{v}: {await Apply(v)} row(s)");
        var end = (string)(await Get("select status || ', ' || address || ', version ' || version from orders"))!;
        log.WriteLine($"RESULT run {run} {how}: {string.Join(", ", rows)}; final {end}");
        Assert.Equal(how switch { "late" or "late, then replayed" => "Paid, old, version 3", "status only, late" => "Cancelled, old, version 3", _ => "Paid, new, version 3" }, end);
    }

    // The relay of the article, with a counter for the broker. Prediction: 0, 3, 3 published; no error.
    [Theory, MemberData(nameof(Relays))]
    public async Task Relay_next_to_a_leader(string how, int run)
    {
        await Run("create table outbox(seq bigint generated always as identity primary key, published_at timestamptz); insert into outbox(published_at) select null from generate_series(1,3)");
        var leader = new NpgsqlConnection(Cs + ";Pooling=false"); await leader.OpenAsync();
        await using (var c = new NpgsqlCommand("select pg_try_advisory_lock(42)", leader)) Assert.True((bool)(await c.ExecuteScalarAsync())!);
        if (how.StartsWith("leader stopped")) { await leader.DisposeAsync(); await Task.Delay(300); }
        var key = how.EndsWith("43") ? 43 : 42;
        var sent = 0;
        for (var pass = 0; pass < 5; pass++) sent += await PublishBatch(key);
        log.WriteLine($"RESULT run {run} {how}: published {sent} of 3 in 5 passes, unpublished {await Get("select count(*) from outbox where published_at is null")}, no error");
        await leader.DisposeAsync();
        Assert.Equal(how == "leader 42, relay 42" ? 0 : 3, sent);
    }
    private async Task<int> PublishBatch(int key)
    {
        await using var conn = new NpgsqlConnection(Cs); await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await using (var l = new NpgsqlCommand($"select pg_try_advisory_xact_lock({key})", conn, tx)) if (!(bool)(await l.ExecuteScalarAsync())!) return 0;
        await using var mark = new NpgsqlCommand("update outbox set published_at = now() where seq in (select seq from outbox where published_at is null order by seq limit 100 for update skip locked)", conn, tx);
        var n = await mark.ExecuteNonQueryAsync();
        await tx.CommitAsync();
        return n;
    }

    // Prediction: the longest insert takes about as long as the normal build, and is short with concurrently.
    [Theory, MemberData(nameof(Builds))]
    public async Task Insert_while_an_index_is_built(string build, int run)
    {
        await Run("create table jobs(id bigint generated always as identity primary key, done bool not null default false, payload text not null); insert into jobs(payload) select repeat('x', 200) from generate_series(1, 1000000)");
        var stop = false; var longest = 0.0; var inserts = 0;
        await using var w = new NpgsqlConnection(Cs); await w.OpenAsync();
        var writer = Task.Run(async () =>
        {
            while (!Volatile.Read(ref stop))
            {
                var one = Stopwatch.StartNew();
                await using var cmd = new NpgsqlCommand("insert into jobs(payload) values ('y')", w) { CommandTimeout = 120 };
                await cmd.ExecuteNonQueryAsync();
                longest = Math.Max(longest, one.Elapsed.TotalMilliseconds); inserts++;
                await Task.Delay(2);
            }
        });
        await Task.Delay(200);
        var clock = Stopwatch.StartNew();
        await Run($"{build} jobs_open on jobs (id) where not done");
        var took = clock.Elapsed.TotalMilliseconds;
        Volatile.Write(ref stop, true); await writer;
        log.WriteLine($"RESULT run {run} {build}: build {took:F0} ms, longest insert {longest:F0} ms, inserts {inserts}");
        if (build.EndsWith("concurrently")) Assert.True(longest < took / 2); else Assert.True(longest > took / 2);
    }

    // Prediction: 25001 inside a transaction; a cancelled build leaves an invalid index; the same name then fails with 42P07; after a drop it works.
    [Theory, MemberData(nameof(Runs))]
    public async Task Limits_of_concurrently(int run)
    {
        await Run("create table jobs(id bigint generated always as identity primary key, done bool not null default false); insert into jobs(done) select false from generate_series(1, 1000)");
        const string sql = "create index concurrently jobs_open on jobs (id) where not done";
        string inTx;
        await using (var c = new NpgsqlConnection(Cs))
        {
            await c.OpenAsync(); await using var tx = await c.BeginTransactionAsync();
            try { await using var cmd = new NpgsqlCommand(sql, c, tx); await cmd.ExecuteNonQueryAsync(); inTx = "ok"; } catch (PostgresException e) { inTx = e.SqlState; }
        }
        string cancelled;
        await using (var old = new NpgsqlConnection(Cs))   // an open transaction that wrote to the table: the build waits for it
        {
            await old.OpenAsync(); await using var tx = await old.BeginTransactionAsync();
            await using (var ins = new NpgsqlCommand("insert into jobs(done) values (false)", old, tx)) await ins.ExecuteNonQueryAsync();
            await using var c = new NpgsqlConnection(Cs + ";Pooling=false"); await c.OpenAsync();
            await using (var set = new NpgsqlCommand("set statement_timeout = '1s'", c)) await set.ExecuteNonQueryAsync();
            try { await using var cmd = new NpgsqlCommand(sql, c); await cmd.ExecuteNonQueryAsync(); cancelled = "ok"; } catch (PostgresException e) { cancelled = e.SqlState; }
            await tx.RollbackAsync();
        }
        var valid = await Get("select indisvalid from pg_index where indexrelid = 'jobs_open'::regclass");
        var again = await Code(sql);
        var drop = await Code("drop index concurrently jobs_open");
        var last = await Code(sql);
        var validNow = await Get("select indisvalid from pg_index where indexrelid = 'jobs_open'::regclass");
        log.WriteLine($"RESULT run {run} concurrently: in a transaction {inTx}; next to an open transaction, 1 s limit {cancelled}, index valid {valid}; again {again}; drop {drop}; again {last}, valid {validNow}");
        Assert.Equal(("25001", "57014", false, "42P07", "ok", "ok", true), (inTx, cancelled, (bool)valid!, again, drop, last, (bool)validNow!));
    }
}
