using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace Orders.Tests;

public abstract class Net(ITestOutputHelper output) : IAsyncLifetime
{
    protected const string Settings = ", set_config('tcp_keepalives_idle', '10', true), set_config('tcp_keepalives_interval', '5', true), set_config('tcp_keepalives_count', '4', true), set_config('tcp_user_timeout', '30000', true)";
    protected readonly string NetName = "n" + Guid.NewGuid().ToString("N");
    protected INetwork Network = null!;
    protected PostgreSqlContainer Pg = null!;
    protected NpgsqlDataSource Db = null!;
    protected void Log(string s) => output.WriteLine("FACT " + s);
    public async Task InitializeAsync()
    {
        Network = new NetworkBuilder().WithName(NetName).Build();
        await Network.CreateAsync();
        Pg = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(Network).WithNetworkAliases("pg").Build();
        await Pg.StartAsync();
        Db = NpgsqlDataSource.Create(Pg.GetConnectionString());
    }
    public async Task DisposeAsync() { await Db.DisposeAsync(); await Pg.DisposeAsync(); await Network.DisposeAsync(); }

    protected async Task<IContainer> Holder(string host, int port, bool settings)
    {
        var c = new ContainerBuilder().WithImage("postgres:17-alpine").WithNetwork(Network)
            .WithEnvironment("PGPASSWORD", "postgres")
            .WithEntrypoint("sh", "-c")
            .WithCommand($"(echo \"begin; select pg_try_advisory_xact_lock(77){(settings ? Settings : "")};\"; sleep 1000) | psql -h {host} -p {port} -U postgres postgres & sleep 1000").Build();
        await c.StartAsync();
        for (var i = 0; i < 100 && !await Held(); i++) await Task.Delay(200);
        Assert.True(await Held());
        await Task.Delay(1000);
        return c;
    }
    protected async Task<bool> Held()
    {
        await using var cmd = Db.CreateCommand("select count(*) from pg_locks where locktype = 'advisory' and granted");
        return (long)(await cmd.ExecuteScalarAsync())! > 0;
    }
    protected async Task<double?> FreeAfter(int max)
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed.TotalSeconds < max) { if (!await Held()) return clock.Elapsed.TotalSeconds; await Task.Delay(200); }
        return null;
    }
    protected static void Docker(string args)
    {
        using var p = Process.Start(new ProcessStartInfo("docker", args) { RedirectStandardError = true })!;
        p.WaitForExit();
        Assert.True(p.ExitCode == 0, p.StandardError.ReadToEnd());
    }
}

public sealed class DirectTests(ITestOutputHelper output) : Net(output)
{
    [Theory]
    [InlineData("kill", false, 90)]
    [InlineData("vanish", false, 90)]
    [InlineData("vanish", true, 90)]
    [InlineData("pause", true, 60)]
    public async Task Direct(string how, bool settings, int max)
    {
        await using var c = await Holder("pg", 5432, settings);
        if (how == "kill") await c.ExecAsync(["pkill", "-9", "psql"]);
        else if (how == "pause") Docker("pause " + c.Id);
        else Docker($"network disconnect -f {NetName} {c.Id}");
        var free = await FreeAfter(max);
        if (how == "pause") Docker("unpause " + c.Id);
        Log($"direct {how} settings={settings}: lock free after {(free is null ? $"more than {max}" : free.Value.ToString("F1"))} s");
        Assert.Equal(how == "kill" || (how == "vanish" && settings), free is not null);
    }
}

public sealed class BouncerTests(ITestOutputHelper output) : Net(output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Through_pgbouncer(bool bouncerSettings)
    {
        var ini = $"""
            [databases]
            * = host=pg port=5432
            [pgbouncer]
            listen_addr = 0.0.0.0
            listen_port = 6432
            auth_type = scram-sha-256
            auth_file = /tmp/userlist.txt
            pool_mode = transaction
            {(bouncerSettings ? "tcp_keepidle = 10\ntcp_keepintvl = 5\ntcp_keepcnt = 4\ntcp_user_timeout = 30000" : "")}
            """;
        await using var b = new ContainerBuilder().WithImage("edoburu/pgbouncer:v1.26.1-p1").WithNetwork(Network).WithNetworkAliases("bouncer")
            .WithResourceMapping(Encoding.UTF8.GetBytes(ini), "/tmp/pgbouncer.ini")
            .WithResourceMapping(Encoding.UTF8.GetBytes("\"postgres\" \"postgres\"\n"), "/tmp/userlist.txt")
            .WithEntrypoint("/usr/bin/pgbouncer").WithCommand("/tmp/pgbouncer.ini")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("process up")).Build();
        await b.StartAsync();
        await using var c = await Holder("bouncer", 6432, true);
        Docker($"network disconnect -f {NetName} {c.Id}");
        var free = await FreeAfter(90);
        Log($"pgbouncer own settings={bouncerSettings}, relay settings=True: lock free after {(free is null ? "more than 90" : free.Value.ToString("F1"))} s");
        Assert.Equal(bouncerSettings, free is not null);
    }
}

public sealed class HealthyTests(ITestOutputHelper output) : Net(output)
{
    [Fact]
    public async Task Slow_batch_and_plain_role()
    {
        await new Schema(Db).EnsureAsync();
        foreach (var sql in new[] { "insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'X', '{}')",
            "create role app login password 'app' nosuperuser", "grant all on all tables in schema public to app" })
        { await using var cmd = Db.CreateCommand(sql); await cmd.ExecuteNonQueryAsync(); }
        await using var app = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(Pg.GetConnectionString()) { Username = "app", Password = "app", MaxPoolSize = 1 }.ConnectionString);
        async Task<string> Show(NpgsqlConnection c, NpgsqlTransaction? tx = null)
        { await using var q = new NpgsqlCommand("select concat_ws('/', current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'), current_setting('tcp_keepalives_count'), current_setting('tcp_user_timeout'))", c, tx); return (string)(await q.ExecuteScalarAsync())!; }
        await using (var c = await app.OpenConnectionAsync()) Log("plain role before: " + await Show(c));
        var slow = new Slow();
        var clock = Stopwatch.StartNew();
        var batch = new OutboxRelay(app, slow, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(100, default);
        var others = 0; var tries = 0;
        var second = new Slow { Wait = TimeSpan.Zero };
        while (!batch.IsCompleted) { others += await new OutboxRelay(Db, second, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(100, default); tries++; await Task.Delay(500); }
        Log($"slow healthy batch: returned {await batch} after {clock.Elapsed.TotalSeconds:F1} s; the other relay published {others} in {tries} tries");
        await using (var c = await app.OpenConnectionAsync()) Log("plain role after: " + await Show(c));
        Assert.Equal((1, 0), (await batch, others));
    }
    private sealed class Slow : IMessagePublisher
    {
        public TimeSpan Wait = TimeSpan.FromSeconds(60);
        public Task PublishAsync(OutboxMessage m, CancellationToken ct) => Task.Delay(Wait, ct);
    }
}

public sealed class MetricTests(ITestOutputHelper output)
{
    [Fact]
    public async Task What_an_exporter_sees_when_a_gauge_gives_no_measurement()
    {
        using var meter = new Meter("probe");
        long? value = null;
        meter.CreateObservableGauge("probe.gauge", () => value is { } v ? new[] { new Measurement<long>(v) } : Array.Empty<Measurement<long>>());
        var items = new List<Metric>();
        using var memory = Sdk.CreateMeterProviderBuilder().AddMeter("probe").AddInMemoryExporter(items).Build();
        using var prom = Sdk.CreateMeterProviderBuilder().AddMeter("probe").AddPrometheusHttpListener(o => { o.Port = 19464; o.ScrapeResponseCacheDurationMilliseconds = 0; }).Build();
        using var http = new HttpClient();
        async Task<string> Read()
        {
            items.Clear();
            memory.ForceFlush();
            var points = new List<string>();
            foreach (var m in items) foreach (ref readonly var p in m.GetMetricPoints()) points.Add(p.GetGaugeLastValueLong().ToString());
            var text = await http.GetStringAsync("http://localhost:19464/metrics");
            var lines = text.Split('\n').Where(l => l.StartsWith("probe")).Select(l => l.Trim());
            return $"in-memory [{string.Join(",", points)}] prometheus [{string.Join(",", lines)}]";
        }
        output.WriteLine("FACT otel before first reading: " + await Read());
        value = 7;
        output.WriteLine("FACT otel with 7: " + await Read());
        value = null;
        output.WriteLine("FACT otel no measurement: " + await Read());
        await Task.Delay(1000);
        output.WriteLine("FACT otel no measurement again: " + await Read());
    }
}
