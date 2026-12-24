using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Npgsql;
using Testcontainers.PostgreSql;
#if EF
using Microsoft.EntityFrameworkCore;
#endif

// repro proxy <tag>                                       deterministic: a proxy drops one connection during the handshake
// repro restart <tag> <runs> <lanes> <gapMs> [extra cs]   real docker stop/start, requests every gapMs, as in the public test
var v = typeof(NpgsqlConnection).Assembly.GetName().Version;
Console.WriteLine($"Npgsql {System.Reflection.CustomAttributeExtensions.GetCustomAttribute<System.Reflection.AssemblyInformationalVersionAttribute>(typeof(NpgsqlConnection).Assembly)?.InformationalVersion} ({v})");
var stackPrinted = 0;
if (args[0] == "restart") NpgsqlLoggingConfiguration.InitializeLogging(new Trace());
if (args[0] == "proxy") await ProxyMode(args[1]); else await RestartMode(args[1], int.Parse(args[2]), int.Parse(args[3]), int.Parse(args[4]), args.Length > 5 ? args[5] : "");
return;

static int FreePort() { var l = new TcpListener(IPAddress.Loopback, 0); l.Start(); var p = ((IPEndPoint)l.LocalEndpoint).Port; l.Stop(); return p; }

static PostgreSqlContainer Pg(string name, int port) => new PostgreSqlBuilder("postgres:17-alpine").WithName(name).WithPortBinding(port, 5432)
    .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 1_000_000_000).Build();

static async Task Raw(string cs)
{
    await using var c = new NpgsqlConnection(cs);
    await c.OpenAsync();
    await using var cmd = new NpgsqlCommand("SELECT 1", c);
    await cmd.ExecuteScalarAsync();
}

static string Describe(Exception e)
{
    var s = new List<string>();
    for (var x = e; x is not null; x = x.InnerException)
        s.Add(x.GetType().Name + (x is PostgresException p ? " " + p.SqlState : "") + (x is ObjectDisposedException o ? $" [{o.ObjectName}]" : ""));
    return string.Join(" <- ", s);
}

async Task<string?> Try(Func<Task> r)
{
    try { await r(); return null; }
    catch (Exception e)
    {
        if (e is ObjectDisposedException && Interlocked.Exchange(ref stackPrinted, 1) == 0) Console.WriteLine("FULL STACK of the first ObjectDisposedException:\n" + e);
        return Describe(e);
    }
}

static string Count(IEnumerable<string?> r) { var l = r.ToList(); return $"{l.Count(x => x != null)}/{l.Count} failed" + string.Concat(l.Where(x => x != null).GroupBy(x => x).Select(g => $"; {g.Count()} x {g.Key}")); }

async Task ProxyMode(string tag)
{
    var port = FreePort();
    await using var pg = Pg($"d44-pg-{tag}", port);
    await pg.StartAsync();
    var proxy = new Proxy(port);
    string Cs(string app, string extra = "") => new NpgsqlConnectionStringBuilder(pg.GetConnectionString() + ";" + extra) { Host = "127.0.0.1", Port = proxy.Port, ApplicationName = app, Timeout = 5 }.ConnectionString;

    async Task Scenario(string name, string drop, string extra = "", int seconds = 0, Func<string, Task>? request = null)
    {
        var cs = Cs(name, extra); request ??= Raw;
        proxy.Arm(drop);
        var first = await Try(() => request(cs));
        proxy.Arm("");
        var next = new List<string?>();
        for (var i = 0; i < 20; i++) next.Add(await Try(() => request(cs)));
        var line = $"RESULT {name}: request 1 {first ?? "ok"}; next 20: {Count(next)}";
        if (seconds > 0)
        {
            var sw = Stopwatch.StartNew(); var all = new List<string?>(); double lastFail = 0;
            while (sw.Elapsed.TotalSeconds < seconds) { var e = await Try(() => request(cs)); all.Add(e); if (e != null) lastFail = sw.Elapsed.TotalSeconds; await Task.Delay(100); }
            line += $"; then {seconds} s of requests: {Count(all)}, last failure at {lastFail:0.0} s";
        }
        var other = new List<string?>(); for (var i = 0; i < 5; i++) other.Add(await Try(() => request(cs + ";Tcp Keepalive=true")));   // a different pool
        await using (var c = new NpgsqlConnection(cs)) NpgsqlConnection.ClearPool(c);
        var cleared = new List<string?>(); for (var i = 0; i < 20; i++) cleared.Add(await Try(() => request(cs)));
        Console.WriteLine($"{line}; a second pool: {Count(other)}; after ClearPool: {Count(cleared)}");
    }

    await Scenario("control-no-drop", "");
    await Scenario("eof-once", "eof", seconds: 30);
    await Scenario("eof-once-gss-disable", "eof", "GSS Encryption Mode=Disable");
    await Scenario("eof-once-no-reset", "eof", "No Reset On Close=true");
    await Scenario("eof-once-lifetime5", "eof", "Connection Lifetime=5", seconds: 10);
    await Scenario("57p03-once", "57P03");

    // ten connections at once, one of them dropped once, then 100 requests one at a time
    {
        var cs = Cs("mixed"); proxy.Arm("eof"); var conns = new List<NpgsqlConnection>();
        for (var i = 0; i < 10; i++) { var c = new NpgsqlConnection(cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand("SELECT 1", c); await cmd.ExecuteScalarAsync(); conns.Add(c); }
        foreach (var c in conns) await c.DisposeAsync();
        var r = new List<string?>(); for (var i = 0; i < 100; i++) r.Add(await Try(() => Raw(cs)));
        Console.WriteLine($"RESULT mixed (1 of 10 connections had the drop): {Count(r)}");
    }
#if EF
    Func<string, Task> Ef(bool retry) => async cs => { await using var db = new Db(cs, retry); await db.Database.ExecuteSqlRawAsync("SELECT 1"); };
    await Scenario("ef-no-retry", "eof", request: Ef(false));
    await Scenario("ef-enable-retry", "eof", request: Ef(true));
#endif
}

async Task RestartMode(string tag, int runs, int lanes, int gap, string extra)
{
    var hits = 0; var done = 0; var kinds = new Dictionary<string, int>();
    await Task.WhenAll(Enumerable.Range(1, lanes).Select(async lane =>
    {
        var port = FreePort();
        await using var pg = Pg($"d44-pg-{tag}-{lane}", port);
        await pg.StartAsync();
        var admin = pg.GetConnectionString() + ";Pooling=false;Timeout=2";
        async Task Accepting() { for (var i = 0; i < 100; i++) { try { await using var c = new NpgsqlConnection(admin); await c.OpenAsync(); return; } catch { await Task.Delay(200); } } throw new TimeoutException(); }
        for (var run = 1; run <= runs / lanes; run++)
        {
            var cs = pg.GetConnectionString() + $";Application Name=r{run};Timeout=5;Command Timeout=5;{extra}";
            var warm = new List<NpgsqlConnection>();
            for (var i = 0; i < 10; i++) { var c = new NpgsqlConnection(cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand("SELECT 1", c); await cmd.ExecuteScalarAsync(); warm.Add(c); }
            foreach (var c in warm) await c.DisposeAsync();
            Trace.Lines.Clear(); var t0 = Stopwatch.GetTimestamp(); var clock = Stopwatch.StartNew(); double stopAt = 0, backAt = double.MaxValue;
            var restart = Task.Run(async () => { await Task.Delay(1000); stopAt = clock.Elapsed.TotalSeconds; await pg.StopAsync(); await pg.StartAsync(); await Accepting(); backAt = clock.Elapsed.TotalSeconds; });
            var o = new List<(double At, string? Error)>();
            while (clock.Elapsed.TotalSeconds < backAt + 2) { var at = clock.Elapsed.TotalSeconds; o.Add((at, await Try(() => Raw(cs)))); await Task.Delay(gap); }
            await restart;
            var disposed = o.Where(x => x.Error?.Contains("ObjectDisposed") == true).ToList();
            var line = $"run {lane}.{run}: stop {stopAt:0.0} s, back {backAt:0.0} s; {Count(o.Select(x => x.Error))}";
            if (disposed.Count > 0)
            {
                var hit = Interlocked.Increment(ref hits); var secs = hit <= 3 ? 30 : 3;
                var late = new List<string?>(); var sw = Stopwatch.StartNew();
                while (sw.Elapsed.TotalSeconds < secs) { late.Add(await Try(() => Raw(cs))); await Task.Delay(100); }
                await using (var c = new NpgsqlConnection(cs)) NpgsqlConnection.ClearPool(c);
                var cleared = new List<string?>(); for (var i = 0; i < 20; i++) cleared.Add(await Try(() => Raw(cs)));
                line = $"HIT {line}; disposed from {disposed[0].At:0.00} s, ok after the first one: {o.Count(x => x.Error == null && x.At > disposed[0].At)}; {secs} s more: {Count(late)}; after ClearPool: {Count(cleared)}";
            }
            // how the opens during the outage went, on this connection string's pool
            var trace = Trace.Lines.Select(x => (At: (x.T - t0) / (double)Stopwatch.Frequency * 1000, x.Text)).Where(x => x.At > 900 && x.At < 2300).ToList();
            line += $"; retried handshakes {trace.Count(x => x.Text.Contains("retrying without"))}";
            if (disposed.Count > 0 || run == 1) line += "\n" + string.Join("\n", trace.Where(x => x.At < (disposed.Count > 0 ? disposed[0].At * 1000 + 20 : 1800)).Take(60).Select(x => $"    {x.At:0.0} ms  {x.Text}"));
            Interlocked.Increment(ref done);
            Console.WriteLine(line);
            await using (var c = new NpgsqlConnection(cs)) NpgsqlConnection.ClearPool(c);
        }
    }));
    Console.WriteLine($"RESULT restart {tag} gap {gap} ms {extra}: {hits} of {done} restarts ended with a pool that throws ObjectDisposedException");
}

// Forwards TCP to PostgreSQL. When armed, it treats ONE connection badly, then forwards again.
sealed class Proxy
{
    readonly TcpListener _l = new(IPAddress.Loopback, 0); readonly int _target; string _next = "";
    public int Port => ((IPEndPoint)_l.LocalEndpoint).Port;
    public void Arm(string what) => _next = what;
    public Proxy(int target) { _target = target; _l.Start(); _ = Loop(); }
    async Task Loop() { while (true) { var c = await _l.AcceptTcpClientAsync(); _ = Handle(c, Interlocked.Exchange(ref _next, "")); } }
    async Task Handle(TcpClient c, string what)
    {
        try
        {
            using (c)
            {
                var s = c.GetStream(); var buf = new byte[4096];
                if (what == "eof") { await s.ReadAsync(buf); return; }               // read the first message, close
                if (what == "57P03")
                {
                    await s.ReadAsync(buf); await s.WriteAsync("N"u8.ToArray());        // SSLRequest: no
                    await s.ReadAsync(buf);                                             // StartupMessage
                    var body = Encoding.ASCII.GetBytes("SFATAL\0VFATAL\0C57P03\0Mthe database system is starting up\0\0");
                    byte[] msg = [(byte)'E', 0, 0, 0, (byte)(body.Length + 4), .. body]; await s.WriteAsync(msg); return;
                }
                using var t = new TcpClient(); await t.ConnectAsync(IPAddress.Loopback, _target); var ts = t.GetStream();
                await Task.WhenAny(s.CopyToAsync(ts), ts.CopyToAsync(s));
            }
        }
        catch { }
    }
}
#if EF
sealed class Db(string cs, bool retry) : DbContext
{
    protected override void OnConfiguring(DbContextOptionsBuilder b) => b.UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); });
}
#endif
