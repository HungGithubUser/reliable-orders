using Xunit;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace HoldLab { public record Note(string Key, string Pad); }

public class AppDb(DbContextOptions<AppDb> o) : DbContext(o)
{
    protected override void OnModelCreating(ModelBuilder b) => b.AddTransactionalOutboxEntities();
}

public class Servers : IAsyncLifetime
{
    public PostgreSqlContainer Pg = new PostgreSqlBuilder().WithImage("postgres:17").Build();
    public RabbitMqContainer Mq = new RabbitMqBuilder().WithImage("rabbitmq:4.2").Build();
    public Task InitializeAsync() => Task.WhenAll(Pg.StartAsync(), Mq.StartAsync());
    public async Task DisposeAsync() { await Pg.DisposeAsync(); await Mq.DisposeAsync(); }
}

public class LogBook : ILoggerProvider, ILogger
{
    public ConcurrentQueue<string> Lines = new();
    public ILogger CreateLogger(string c) => this;
    public void Dispose() { }
    public IDisposable? BeginScope<T>(T s) where T : notnull => null;
    public bool IsEnabled(LogLevel l) => l >= LogLevel.Warning;
    public void Log<T>(LogLevel l, EventId e, T s, Exception? x, Func<T, Exception?, string> f) => Lines.Enqueue(f(s, x));
    public int Count(string t) => Lines.Count(x => x.Contains(t));
}

/// One database, one ok queue and one full queue per test.
public class Lab : IAsyncDisposable
{
    readonly Servers _s;
    public readonly string Name = "t" + Guid.NewGuid().ToString("N")[..10];
    public readonly LogBook Log = new();
    public readonly List<IHost> Services = [];
    public readonly ConcurrentQueue<(string Key, DateTime At)> Ok = new();
    public readonly List<string> Expected = [];
    public readonly ConcurrentDictionary<string, DateTime> SavedAt = new();
    IHost _producer = null!;
    IConnection _con = null!;
    IChannel _ch = null!;
    public string Cs = "";
    public string OkX => Name + "-ok";
    public string BadX => Name + "-bad";

    Lab(Servers s) => _s = s;

    public static async Task<Lab> Create(Servers s, int instances, bool full)
    {
        var l = new Lab(s);
        await using (var c = new NpgsqlConnection(s.Pg.GetConnectionString()))
        {
            await c.OpenAsync();
            await new NpgsqlCommand($"CREATE DATABASE {l.Name}", c).ExecuteNonQueryAsync();
        }
        l.Cs = new NpgsqlConnectionStringBuilder(s.Pg.GetConnectionString()) { Database = l.Name }.ToString();
        await using (var db = new AppDb(new DbContextOptionsBuilder<AppDb>().UseNpgsql(l.Cs).Options)) await db.Database.EnsureCreatedAsync();

        l._con = await new ConnectionFactory { Uri = new Uri(s.Mq.GetConnectionString()) }.CreateConnectionAsync();
        l._ch = await l._con.CreateChannelAsync();
        foreach (var x in new[] { l.OkX, l.BadX })
        {
            await l._ch.ExchangeDeclareAsync(x, "fanout", true, false);
            var args = full && x == l.BadX ? new Dictionary<string, object?> { ["x-max-length"] = 1, ["x-overflow"] = "reject-publish" } : null;
            await l._ch.QueueDeclareAsync(x, true, false, false, args);
            await l._ch.QueueBindAsync(x, x, "");
        }
        if (full) { await l._ch.BasicPublishAsync("", l.BadX, Encoding.UTF8.GetBytes("filler")); await Task.Delay(300); }
        var consumer = new AsyncEventingBasicConsumer(l._ch);
        consumer.ReceivedAsync += (_, e) => { l.Ok.Enqueue((Key(e.Body), DateTime.UtcNow)); return Task.CompletedTask; };
        await l._ch.BasicConsumeAsync(l.OkX, true, consumer);

        l._producer = await l.Start(false);
        for (var i = 0; i < instances; i++) l.Services.Add(await l.Start(true));
        await l.Psql("create.sql", Guid.Empty.ToString());
        return l;
    }

    static string Key(ReadOnlyMemory<byte> b)
    {
        using var d = JsonDocument.Parse(b);
        return d.RootElement.GetProperty("message").GetProperty("key").GetString()!;
    }

    public async Task<IHost> Start(bool deliver)
    {
        var b = Host.CreateApplicationBuilder();
        b.Logging.ClearProviders();
        b.Logging.AddProvider(Log);
        b.Services.AddDbContext<AppDb>(o => o.UseNpgsql(Cs));
        b.Services.AddMassTransit(x =>
        {
            x.AddEntityFrameworkOutbox<AppDb>(o =>
            {
                o.UsePostgres();
                o.QueryDelay = TimeSpan.FromSeconds(1);
                o.UseBusOutbox(u => { if (!deliver) u.DisableDeliveryService(); });
            });
            x.UsingRabbitMq((_, c) => c.Host(new Uri(_s.Mq.GetConnectionString())));
        });
        var h = b.Build();
        await h.StartAsync();
        return h;
    }

    public async Task StopAll() { foreach (var h in Services) { await h.StopAsync(); h.Dispose(); } Services.Clear(); }
    public async Task StartAll(int n) { for (var i = 0; i < n; i++) Services.Add(await Start(true)); }

    /// One scope, one SaveChanges, so one outbox. "b:" goes to the bad destination, anything else to the ok one.
    public async Task Save(params string[] keys) => await SaveFrom(_producer, 0, keys);

    public async Task SaveFrom(IHost h, int pad, params string[] keys)
    {
        await using var sc = h.Services.CreateAsyncScope();
        var db = sc.ServiceProvider.GetRequiredService<AppDb>();
        var p = sc.ServiceProvider.GetRequiredService<ISendEndpointProvider>();
        foreach (var k in keys)
        {
            var e = await p.GetSendEndpoint(new Uri("exchange:" + (k.StartsWith("b:") ? BadX : OkX)));
            await e.Send(new HoldLab.Note(k, new string('x', pad)));
            lock (Expected) Expected.Add(k);
        }
        await db.SaveChangesAsync();
        foreach (var k in keys) SavedAt[k] = DateTime.UtcNow;
    }

    /// The outbox ID as a reader would find it: from the log line.
    public async Task<string> IdFromLog(int seconds = 40)
    {
        var end = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < end)
        {
            foreach (var x in Log.Lines)
            {
                var m = Regex.Match(x, @"Outbox Send (?:Timeout after [0-9:.]+|Fault): ([0-9a-f-]{36})");
                if (m.Success) return m.Groups[1].Value;
            }
            await Task.Delay(50);
        }
        throw new Exception("no log line with an outbox ID");
    }

    public async Task<(double Seconds, string Out)> PsqlText(string sql)
    {
        var path = "/tmp/" + Guid.NewGuid().ToString("N") + ".sql";
        await _s.Pg.CopyAsync(Encoding.UTF8.GetBytes(sql), path);
        var cb = new NpgsqlConnectionStringBuilder(Cs);
        var w = Stopwatch.StartNew();
        var r = await _s.Pg.ExecAsync(["psql", "-h", "127.0.0.1", "-U", cb.Username!, "-d", Name, "-f", path]);
        return (w.Elapsed.TotalSeconds, Regex.Replace(r.Stdout + r.Stderr, @"\s+", " ").Trim());
    }

    public static string Sql(string file, string id) => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, file)).Replace("<id>", id);
    public Task<(double Seconds, string Out)> Psql(string file, string id) => PsqlText(Sql(file, id));

    public async Task<string> Q(string sql)
    {
        await using var c = new NpgsqlConnection(Cs);
        await c.OpenAsync();
        await using var r = await new NpgsqlCommand(sql, c).ExecuteReaderAsync();
        var rows = new List<string>();
        while (await r.ReadAsync()) rows.Add(string.Join(",", Enumerable.Range(0, r.FieldCount).Select(i => r.IsDBNull(i) ? "null" : r.GetValue(i).ToString())));
        return string.Join(" | ", rows);
    }

    public Task<string> Tables() => Q("""SELECT (SELECT count(*) FROM "OutboxState"), (SELECT count(*) FROM "OutboxMessage"), (SELECT count(*) FROM "HeldOutboxState"), (SELECT count(*) FROM "HeldOutboxMessage")""");

    /// Waits until a delivery attempt has the row of this outbox locked.
    public async Task AttemptRunning(string? id = null)
    {
        var where = id == null ? "" : $"""WHERE "OutboxId" = '{id}'""";
        var end = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < end)
        {
            await using var c = new NpgsqlConnection(Cs);
            await c.OpenAsync();
            await using var t = await c.BeginTransactionAsync();
            var free = await new NpgsqlCommand($"""SELECT count(*) FROM (SELECT 1 FROM "OutboxState" {where} FOR UPDATE SKIP LOCKED) x""", c, t).ExecuteScalarAsync();
            var all = await new NpgsqlCommand($"""SELECT count(*) FROM "OutboxState" {where}""", c, t).ExecuteScalarAsync();
            await t.RollbackAsync();
            if ((long)all! > (long)free!) return;
            await Task.Delay(50);
        }
        throw new Exception("no attempt seen");
    }

    public async Task<double> UntilOk(int seconds, params string[] keys)
    {
        var w = Stopwatch.StartNew();
        while (w.Elapsed.TotalSeconds < seconds)
        {
            var have = Ok.Select(x => x.Key).ToHashSet();
            if (keys.All(have.Contains)) return w.Elapsed.TotalSeconds;
            await Task.Delay(10);
        }
        return -1;
    }

    public int OkCount(params string[] keys) => Ok.Count(x => keys.Contains(x.Key));
    public async Task EmptyFullQueue() => await _ch.QueuePurgeAsync(BadX);
    public async Task<uint> BadReady() => await _ch.MessageCountAsync(BadX);

    public async Task<double> UntilBad(int seconds, uint n = 1)
    {
        var w = Stopwatch.StartNew();
        while (w.Elapsed.TotalSeconds < seconds) { if (await BadReady() >= n) return w.Elapsed.TotalSeconds; await Task.Delay(20); }
        return -1;
    }

    public async Task Limit(int bytes)
    {
        var r = await _s.Mq.ExecAsync(["rabbitmqctl", "eval", $"application:set_env(rabbit, max_message_size, {bytes}), persistent_term:put(max_message_size, {bytes})."]);
        if (r.ExitCode != 0) throw new Exception(r.Stderr);
    }

    readonly List<string> _bad = [];
    async Task DrainBad()
    {
        while (await _ch.BasicGetAsync(BadX, true) is { } g)
        {
            var s = Encoding.UTF8.GetString(g.Body.Span[..Math.Min(20, g.Body.Length)]);
            if (!s.StartsWith("filler")) _bad.Add(Key(g.Body));
        }
    }

    /// Waits for empty outbox tables, then 12 s more, and compares what arrived with what was saved.
    public async Task<(int Lost, int Dup, string Text)> Final(int seconds = 60)
    {
        var w = Stopwatch.StartNew();
        while (w.Elapsed.TotalSeconds < seconds)
        {
            await DrainBad();
            if (await Q("""SELECT count(*) FROM "OutboxState" """) == "0") break;
            await Task.Delay(200);
        }
        for (var i = 0; i < 12; i++) { await DrainBad(); await Task.Delay(1000); }
        var got = Ok.Select(x => x.Key).Concat(_bad).GroupBy(x => x).ToDictionary(g => g.Key, g => g.Count());
        var lost = Expected.Where(k => !got.ContainsKey(k)).ToList();
        var dup = got.Where(g => g.Value > 1).Select(g => g.Key).ToList();
        var odd = Log.Lines.Where(x => !x.Contains("Outbox Send")).Select(x => x.Split('\n')[0]).GroupBy(x => x[..Math.Min(70, x.Length)]).Select(g => $"{g.Count()}x {g.Key}");
        return (lost.Count, dup.Count, $"saved={Expected.Count} lost={lost.Count}[{string.Join(' ', lost)}] duplicate={dup.Count}[{string.Join(' ', dup)}] tables(state,msg,heldstate,heldmsg)={await Tables()} logTimeout={Log.Count("Outbox Send Timeout")} logFault={Log.Count("Outbox Send Fault")} other=[{string.Join("; ", odd)}]");
    }

    public async ValueTask DisposeAsync()
    {
        await StopAll();
        await _producer.StopAsync();
        _producer.Dispose();
        await _con.DisposeAsync();
    }
}
