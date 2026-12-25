using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// The Npgsql connection pool after PostgreSQL restarts. A service has a warm pool (10 idle connections). Then PostgreSQL
// restarts (docker stop + docker start of the same container; the postgres image stops with SIGINT, a "fast" shutdown) or all
// of the pool's backends are killed with pg_terminate_backend while the server stays up. When the server accepts connections
// again, we send requests (open, SELECT 1 or an EF query, close) and record which ones fail, with what, and how long they take.
// The container gets a fixed host port, so its address does not change across the restart, as with a real database host.
// Each scenario uses its own Application Name, so it gets its own pool, and we can count its backends in pg_stat_activity.
public sealed class FixRFinalCancelled : IAsyncLifetime
{
    public readonly int Port = FreePort();
    public readonly PostgreSqlContainer Postgres;

    public FixRFinalCancelled() =>
        Postgres = new PostgreSqlBuilder("postgres:17-alpine").WithPortBinding(Port, 5432).Build();

    static int FreePort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return port;
    }

    public async Task InitializeAsync()
    {
        await Postgres.StartAsync();
        await using var db = new PoolRFinalCancelled.ItemsDb(Postgres.GetConnectionString(), retry: false);
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => Postgres.DisposeAsync().AsTask();
}

public sealed class PoolRFinalCancelled(FixRFinalCancelled fx, ITestOutputHelper output) : IClassFixture<FixRFinalCancelled>
{
    const int Warm = 10;      // idle connections in the pool before the restart
    const int Requests = 20;  // requests sent after the server is back

    void Log(string s) => output.WriteLine(s);

    string Cs(string app, string extra = "") =>
        fx.Postgres.GetConnectionString() + $";Application Name={app};Timeout=5;Command Timeout=5;{extra}";

    string Admin => fx.Postgres.GetConnectionString() + ";Pooling=false;Timeout=2";

    public sealed class Item { public int Id { get; set; } }

    // Counts what EF actually sent, and every command or connection failure, including the ones a retry hid.
    public sealed class AttemptCounter : IDbCommandInterceptor, IDbConnectionInterceptor
    {
        public int Commands;
        public readonly ConcurrentQueue<string> Failures = new();
        public ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<DbDataReader> r, CancellationToken ct = default)
        { Interlocked.Increment(ref Commands); return ValueTask.FromResult(r); }
        public Task CommandFailedAsync(DbCommand c, CommandErrorEventData e, CancellationToken ct = default)
        { Failures.Enqueue("command: " + Describe(e.Exception)); return Task.CompletedTask; }
        public Task ConnectionFailedAsync(DbConnection c, ConnectionErrorEventData e, CancellationToken ct = default)
        { Failures.Enqueue("open: " + Describe(e.Exception)); return Task.CompletedTask; }
    }

    public sealed class ItemsDb(string cs, bool retry, AttemptCounter? counter = null) : DbContext
    {
        public DbSet<Item> Items => Set<Item>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) => b
            .UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); })   // EF defaults: 6 retries, max delay 30 s
            .AddInterceptors(counter is null ? [] : [counter]);
    }

    // Exception chain, outermost first: type, SqlState for PostgresException, IsTransient for Npgsql exceptions.
    public static string Describe(Exception e)
    {
        var parts = new List<string>();
        for (var x = e; x is not null; x = x.InnerException)
        {
            var s = x.GetType().Name;
            if (x is PostgresException p) s += $" {p.SqlState}";
            if (x is NpgsqlException n) s += $" (IsTransient={n.IsTransient})";
            parts.Add(s);
        }
        return (e.Data["phase"] is string phase ? phase + ": " : "") + string.Join(" <- ", parts);
    }

    public sealed record Outcome(int Index, double AtSeconds, double Ms, string? Error);

    static async Task<Outcome> Timed(int index, Stopwatch clock, Func<Task> request)
    {
        var at = clock.Elapsed.TotalSeconds;
        var sw = Stopwatch.StartNew();
        try { await request(); return new(index, at, sw.Elapsed.TotalMilliseconds, null); }
        catch (Exception e) { return new(index, at, sw.Elapsed.TotalMilliseconds, Describe(e)); }
    }

    static async Task RawRequest(string cs)
    {
        await using var c = new NpgsqlConnection(cs);
        await Phase("open", () => c.OpenAsync());
        await using var cmd = new NpgsqlCommand("SELECT 1", c);
        await Phase("query", () => cmd.ExecuteScalarAsync());
    }

    // Tags an exception with the step that threw it, so the output shows whether Open or the query failed.
    static async Task Phase(string phase, Func<Task> step)
    {
        try { await step(); }
        catch (Exception e) { e.Data["phase"] = phase; throw; }
    }

    static async Task EfRequest(string cs, bool retry, AttemptCounter counter)
    {
        await using var db = new ItemsDb(cs, retry, counter);
        await db.Items.CountAsync();
    }

    async Task<long> Backends(string app)
    {
        await using var c = new NpgsqlConnection(Admin);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE application_name = @a", c);
        cmd.Parameters.AddWithValue("a", app);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    // Opens `Warm` connections at the same time, uses each, then closes them all: the pool now holds `Warm` idle connections.
    static async Task WarmRaw(string cs)
    {
        var conns = new List<NpgsqlConnection>();
        for (var i = 0; i < Warm; i++) { var c = new NpgsqlConnection(cs); await c.OpenAsync(); conns.Add(c); }
        foreach (var c in conns) { await using var cmd = new NpgsqlCommand("SELECT 1", c); await cmd.ExecuteScalarAsync(); }
        foreach (var c in conns) await c.DisposeAsync();
    }

    static async Task WarmEf(string cs, bool retry)
    {
        var dbs = new List<ItemsDb>();
        for (var i = 0; i < Warm; i++) { var db = new ItemsDb(cs, retry); await db.Database.OpenConnectionAsync(); dbs.Add(db); }
        foreach (var db in dbs) await db.DisposeAsync();
    }

    async Task WaitUntilAccepting()
    {
        for (var i = 0; i < 100; i++)
        {
            try { await using var c = new NpgsqlConnection(Admin); await c.OpenAsync(); return; }
            catch { await Task.Delay(200); }
        }
        throw new TimeoutException("PostgreSQL did not come back");
    }

    // docker stop + docker start, then wait until a fresh unpooled connection succeeds. Returns seconds.
    async Task<double> RestartPostgres()
    {
        var sw = Stopwatch.StartNew();
        await fx.Postgres.StopAsync();
        await fx.Postgres.StartAsync();
        await WaitUntilAccepting();
        Assert.Equal(fx.Port, fx.Postgres.GetMappedPublicPort(5432));   // same address after the restart
        return sw.Elapsed.TotalSeconds;
    }

    async Task<long> TerminateBackends(string app)
    {
        await using var c = new NpgsqlConnection(Admin);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = @a) t", c);
        cmd.Parameters.AddWithValue("a", app);
        var killed = (long)(await cmd.ExecuteScalarAsync())!;
        for (var i = 0; i < 50 && await Backends(app) > 0; i++) await Task.Delay(100);
        return killed;
    }

    static string Summary(IReadOnlyList<Outcome> outcomes)
    {
        var failed = outcomes.Where(o => o.Error is not null).ToList();
        var errors = string.Join("; ", failed.GroupBy(o => o.Error).Select(g => $"{g.Count()} x {g.Key}"));
        var failedAt = string.Join(",", failed.Select(o => $"#{o.Index}({o.Ms:0}ms)"));
        return $"failed {failed.Count}/{outcomes.Count}" + (failed.Count > 0 ? $" at {failedAt}: {errors}" : "")
            + $"; first request {outcomes[0].Ms:0}ms; slowest ok {outcomes.Where(o => o.Error is null).Select(o => o.Ms).DefaultIfEmpty(0).Max():0}ms";
    }

    public enum Raw
    {
        RestartSequential, RestartParallel, TerminateSequential, TerminateParallel, KillOneBackend9, RestartThenClearPool,
        RestartIdleLifetime2s, RestartConnectionLifetime2s, RestartKeepalive1s, RestartTcpKeepalive,
    }

    // `Warm` requests at once: each opens its connection, waits until all have opened, then runs its query.
    static async Task<Outcome[]> Burst(string cs, Stopwatch clock)
    {
        var opened = 0;
        var allOpen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task One()
        {
            await using var c = new NpgsqlConnection(cs);
            try { await Phase("open", () => c.OpenAsync()); }
            finally { if (Interlocked.Increment(ref opened) == Warm) allOpen.SetResult(); }
            await allOpen.Task;
            await using var cmd = new NpgsqlCommand("SELECT 1", c);
            await Phase("query", () => cmd.ExecuteScalarAsync());
        }
        return await Task.WhenAll(Enumerable.Range(1, Warm).Select(i => Timed(i, clock, One)));
    }

    [Theory]
    [InlineData(Raw.RestartSequential, 0)]
    [InlineData(Raw.RestartSequential, 3)]
    [InlineData(Raw.RestartParallel, 0)]
    [InlineData(Raw.TerminateSequential, 0)]
    [InlineData(Raw.TerminateParallel, 0)]
    [InlineData(Raw.KillOneBackend9, 0)]
    [InlineData(Raw.RestartThenClearPool, 0)]
    [InlineData(Raw.RestartIdleLifetime2s, 0)]
    [InlineData(Raw.RestartIdleLifetime2s, 3)]
    [InlineData(Raw.RestartConnectionLifetime2s, 0)]
    [InlineData(Raw.RestartConnectionLifetime2s, 3)]
    [InlineData(Raw.RestartKeepalive1s, 0)]
    [InlineData(Raw.RestartKeepalive1s, 3)]
    [InlineData(Raw.RestartTcpKeepalive, 3)]
    public async Task Npgsql_pool_after_the_server_comes_back(Raw scenario, int waitSeconds)
    {
        var app = $"raw_{scenario}_{waitSeconds}".ToLowerInvariant();
        var extra = scenario switch
        {
            Raw.RestartIdleLifetime2s => "Connection Idle Lifetime=2;Connection Pruning Interval=1",
            Raw.RestartConnectionLifetime2s => "Connection Lifetime=2",
            Raw.RestartKeepalive1s => "Keepalive=1",
            Raw.RestartTcpKeepalive => "Tcp Keepalive=true",
            _ => "",
        };
        var cs = Cs(app, extra);
        await WarmRaw(cs);
        var before = await Backends(app);

        string what;
        if (scenario is Raw.TerminateSequential or Raw.TerminateParallel)
            what = $"pg_terminate_backend killed {await TerminateBackends(app)} backends";
        else if (scenario == Raw.KillOneBackend9)
        {
            // What the Linux OOM killer does: SIGKILL one backend. The postmaster then resets every other backend and recovers.
            int pid;
            await using (var c = new NpgsqlConnection(Admin))
            {
                await c.OpenAsync();
                await using var cmd = new NpgsqlCommand("SELECT pid FROM pg_stat_activity WHERE application_name = @a LIMIT 1", c);
                cmd.Parameters.AddWithValue("a", app);
                pid = (int)(await cmd.ExecuteScalarAsync())!;
            }
            var sw = Stopwatch.StartNew();
            var kill = await fx.Postgres.ExecAsync(["kill", "-9", pid.ToString()]);
            Assert.Equal(0, kill.ExitCode);
            await Task.Delay(300);
            await WaitUntilAccepting();
            what = $"kill -9 of one backend, accepting again after {sw.Elapsed.TotalSeconds:0.0} s";
        }
        else what = $"restart took {await RestartPostgres():0.0} s";
        if (scenario == Raw.RestartThenClearPool)
        {
            await using var c = new NpgsqlConnection(cs);
            NpgsqlConnection.ClearPool(c);
        }
        await Task.Delay(TimeSpan.FromSeconds(waitSeconds));

        var clock = Stopwatch.StartNew();
        var outcomes = new List<Outcome>();
        var parallel = scenario is Raw.RestartParallel or Raw.TerminateParallel;
        if (parallel) outcomes.AddRange(await Burst(cs, clock));
        for (var i = outcomes.Count + 1; i <= Requests; i++) outcomes.Add(await Timed(i, clock, () => RawRequest(cs)));
        var after = await Backends(app);

        Log($"Npgsql {scenario}{(extra == "" ? "" : $" ({extra})")}: {before} idle before, {what}, then {waitSeconds} s idle; "
            + $"{(parallel ? $"first {Warm} requests at once, rest sequential" : "sequential")}: {Summary(outcomes)}; backends after {after}");

        var failures = outcomes.Count(o => o.Error is not null);
        Assert.Equal(Warm, before);
        switch (scenario, waitSeconds)
        {
            case (Raw.RestartSequential or Raw.TerminateSequential or Raw.KillOneBackend9 or Raw.RestartTcpKeepalive, _):
                Assert.Equal(1, failures);                    // one broken connection, then Npgsql clears the rest of the pool
                Assert.NotNull(outcomes[0].Error);
                break;
            case (Raw.RestartIdleLifetime2s or Raw.RestartConnectionLifetime2s or Raw.RestartKeepalive1s, 0):
                // A race: the setting's timer or age check against the first request. Locally the request always won
                // (1 failure); on a GitHub Actions runner the 1-second keepalive ping won once (0 failures).
                Assert.InRange(failures, 0, 1);
                if (failures == 1) Assert.NotNull(outcomes[0].Error);
                break;
            case (Raw.RestartParallel or Raw.TerminateParallel, _):
                Assert.Equal(Warm, failures);                 // every request already holding a dead connection fails
                Assert.All(outcomes.Skip(Warm), o => Assert.Null(o.Error));
                break;
            default:
                Assert.Equal(0, failures);
                break;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EF_Core_after_a_restart(bool retry)
    {
        var app = $"ef_retry_{retry}".ToLowerInvariant();
        var cs = Cs(app);
        await WarmEf(cs, retry);
        var before = await Backends(app);
        var restart = await RestartPostgres();

        var counter = new AttemptCounter();
        var clock = Stopwatch.StartNew();
        var outcomes = new List<Outcome>();
        for (var i = 1; i <= Requests; i++) outcomes.Add(await Timed(i, clock, () => EfRequest(cs, retry, counter)));

        var hidden = counter.Failures.ToArray();
        Log($"EF Core EnableRetryOnFailure={retry}: {before} idle before, restart took {restart:0.0} s; sequential: {Summary(outcomes)}; "
            + $"commands sent {counter.Commands} for {Requests} requests; failures seen by the interceptor {hidden.Length}"
            + (hidden.Length > 0 ? $": {string.Join("; ", hidden.GroupBy(h => h).Select(g => $"{g.Count()} x {g.Key}"))}" : ""));

        Assert.Equal(Warm, before);
        var surfaced = outcomes.Count(o => o.Error is not null);
        Assert.Equal(1, hidden.Length);
        if (retry) { Assert.Equal(0, surfaced); Assert.Equal(Requests + 1, counter.Commands); }
        else { Assert.Equal(1, surfaced); Assert.Equal(Requests, counter.Commands); }
    }

    public enum During { Npgsql, EfNoRetry, EfRetry }

    // Requests keep coming while PostgreSQL restarts: one at a time, 100 ms apart, from 1 s before the restart until 2 s after.
    [Theory]
    [InlineData(During.Npgsql)]
    [InlineData(During.EfNoRetry)]
    [InlineData(During.EfRetry)]
    public async Task Requests_during_the_restart(During kind)
    {
        var app = $"during_{kind}".ToLowerInvariant();
        var cs = Cs(app);
        if (kind == During.Npgsql) await WarmRaw(cs); else await WarmEf(cs, kind == During.EfRetry);
        var counter = new AttemptCounter();
        Func<Task> request = kind == During.Npgsql ? () => RawRequest(cs) : () => EfRequest(cs, kind == During.EfRetry, counter);

        var clock = Stopwatch.StartNew();
        var outcomes = new List<Outcome>();
        double stopAt = 0, backAt = double.MaxValue;
        var restart = Task.Run(async () =>
        {
            await Task.Delay(1000);
            stopAt = clock.Elapsed.TotalSeconds;
            await fx.Postgres.StopAsync();
            await fx.Postgres.StartAsync();
            throw new TaskCanceledException("restart failed");
#pragma warning disable CS0162
            await WaitUntilAccepting();
            backAt = clock.Elapsed.TotalSeconds;
        });
        var i = 0;
        while (!restart.IsFaulted && !restart.IsCanceled && clock.Elapsed.TotalSeconds < backAt + 2)   // a failed restart ends the loop, and "await restart" reports it
        {
            if (clock.Elapsed.TotalSeconds > 60) throw new Exception("HANG: still looping after 60 s");
            outcomes.Add(await Timed(++i, clock, request));
            await Task.Delay(100);
        }
        await restart;

        var failed = outcomes.Where(o => o.Error is not null).ToList();
        var firstOkAfterBack = outcomes.FirstOrDefault(o => o.Error is null && o.AtSeconds >= backAt);
        var errors = string.Join("; ", failed.GroupBy(o => o.Error).Select(g => $"{g.Count()} x {g.Key}"));
        var hidden = counter.Failures.ToArray();
        Log($"During restart, {kind}: stop at {stopAt:0.0} s, accepting again at {backAt:0.0} s; {outcomes.Count} requests, "
            + $"{failed.Count} failed" + (failed.Count > 0 ? $" (from {failed.First().AtSeconds:0.0} s to {failed.Last().AtSeconds:0.0} s): {errors}" : "")
            + $"; slowest request {outcomes.Max(o => o.Ms):0}ms"
            + (kind == During.Npgsql ? "" : $"; failures seen by the interceptor {hidden.Length}"));
        if (hidden.Length > 0)
            Log($"  interceptor saw: {string.Join("; ", hidden.GroupBy(h => h).Select(g => $"{g.Count()} x {g.Key}"))}");

        Assert.NotNull(firstOkAfterBack);
        Assert.All(outcomes.Where(o => o.AtSeconds > backAt + 0.5), o => Assert.Null(o.Error));
        if (kind == During.EfRetry) { Assert.Empty(failed); Assert.NotEmpty(hidden); }
        else Assert.NotEmpty(failed);
    }
}
