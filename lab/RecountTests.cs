using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using DotNet.Testcontainers.Containers;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using OldService;
using RabbitMQ.Client;
using Shop;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

/// <summary>v8 and Wolverine as separate processes, stopped with SIGTERM or killed with SIGKILL while there is work.</summary>
public sealed partial class RecountTests(ITestOutputHelper output) : IAsyncLifetime
{
    PostgreSqlContainer _pg = null!;
    RabbitMqContainer _mq = null!;
    IHost _otherTeam = null!;
    readonly List<Service> _started = [];
    readonly List<Guid> _published = [];
    readonly Dictionary<Guid, List<string>> _confirmed = [];
    static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    // ---- (a) and (b): rows of the consumer outbox (InboxMessageId)

    [Fact]
    public async Task A1_normal_stop_under_load()
    {
        var left = new List<string>();
        for (var round = 1; round <= 10; round++)
        {
            var v8 = await V8Async(consume: true, send: true);
            await CountIsZeroThreeTimesAsync();
            await PublishAsync(300);
            await WorkedAsync(100 + round * 5);
            var (code, seconds) = await v8.TermAsync();
            left.Add($"{await RowsAsync()} exit {code} in {seconds:0.0}s, queue {await QueueAsync("orders")}");
        }
        foreach (var l in left) Say("after normal stop: " + l);
        var last = await V8Async(true, true);
        await QuietAsync();
        await last.TermAsync();
        await ReportAsync("end, all v8");
    }

    [Fact]
    public async Task A2_kill_then_Wolverine_takes_the_queue()
    {
        await KillUntilInboxRowsAsync();
        var stuck = await StuckOrdersAsync();
        var wolverine = await WolverineAsync();
        await QuietAsync();
        await Task.Delay(Wait);
        await ReportAsync("Wolverine ran", stuck);

        var sender = await V8Async(consume: false, send: true);
        await Task.Delay(Wait);
        Say($"v8 without consumers, {Wait.TotalSeconds} s next to Wolverine: {await RowsAsync()}");
        await sender.TermAsync();
        await wolverine.TermAsync();

        var full = await V8Async(consume: true, send: true);
        await Task.Delay(Wait);
        Say($"v8 with consumers, {Wait.TotalSeconds} s, Wolverine stopped: {await RowsAsync()}");
        await full.TermAsync();

        // The rows as bus-outbox rows: one OutboxState per old message.
        Say("converted: " + await SqlAsync("""
            with ids as (select "InboxMessageId" m, "InboxConsumerId" c, gen_random_uuid() o from "OutboxMessage" where "InboxMessageId" is not null group by 1, 2),
            s as (insert into "OutboxState" ("OutboxId", "LockId", "Created") select o, gen_random_uuid(), now() from ids),
            u as (update "OutboxMessage" x set "OutboxId" = ids.o, "InboxMessageId" = null, "InboxConsumerId" = null
                  from ids where x."InboxMessageId" = ids.m and x."InboxConsumerId" = ids.c returning 1)
            select count(*) from u
            """));
        sender = await V8Async(consume: false, send: true);
        await Task.Delay(TimeSpan.FromSeconds(10));
        await sender.TermAsync();
        await ReportAsync("after the conversion", stuck);
    }

    [Fact]
    public async Task B1_kill_then_v8_without_consumers_then_v8_with_consumers()
    {
        await KillUntilInboxRowsAsync();
        var stuck = await StuckOrdersAsync();
        var before = await RowsAsync();
        var sender = await V8Async(consume: false, send: true);
        await Task.Delay(Wait);
        Say($"v8 without consumers for {Wait.TotalSeconds} s: before {before}, after {await RowsAsync()}, queue {await QueueAsync("orders")}");
        await sender.TermAsync();

        var full = await V8Async(consume: true, send: true);
        var watch = Stopwatch.StartNew();
        await QuietAsync();
        Say($"v8 with consumers: {await RowsAsync()} after {watch.Elapsed.TotalSeconds:0} s");
        await full.TermAsync();
        Say($"after its normal stop: {await RowsAsync()}");
        var wolverine = await WolverineAsync();
        await PublishAsync(10);
        await QuietAsync();
        await wolverine.TermAsync();
        await ReportAsync("end", stuck);
    }

    // ---- (a) and (b): rows of the bus outbox (OutboxId), from a job that was not stopped

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task B2_job_still_writes(bool kill)
    {
        var rounds = 0;
        do
        {
            var v8 = await V8Async(consume: true, send: true, job: true);
            await Task.Delay(4000 + rounds * 37);
            await UntilAsync("count 0 while the job runs", async () => await SqlAsync("""select count(*) from "OutboxMessage" """) == "0");
            await Task.Delay(rounds % 10 * 10);
            if (kill) await v8.KillAsync(); else await v8.TermAsync();
            Say($"round {++rounds}: {await RowsAsync()}");
        } while (!(await RowsAsync()).Contains("OutboxId x") && rounds < 25);

        var wolverine = await WolverineAsync();
        await QuietAsync();
        await Task.Delay(Wait);
        Say($"Wolverine ran {Wait.TotalSeconds} s: {await RowsAsync()}");
        _published.AddRange((await SqlAsync("select string_agg(id::text, ',') from orders")).Split(',').Select(Guid.Parse));
        await ReportAsync("before the repair");
        var sender = await V8Async(consume: false, send: true);
        await Task.Delay(TimeSpan.FromSeconds(10));
        await QuietAsync();
        await sender.TermAsync();
        await wolverine.TermAsync();
        await ReportAsync("after v8 without consumers");
    }

    // ---- (c): both consume the same queue

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task C_both_consume_at_once(bool kill)
    {
        var v8 = await V8Async(consume: true, send: true);
        await CountIsZeroThreeTimesAsync();
        using var stop = new CancellationTokenSource();
        var load = Task.Run(async () =>
        {
            for (var i = 0; !stop.IsCancellationRequested; i++)
            {
                await PublishAsync(20);
                if (i % 5 == 0) { await PublishAsync(1, "temporary"); await PublishAsync(1, "poison"); }
                await Task.Delay(100);
            }
        });
        await Task.Delay(2000);
        var wolverine = await WolverineAsync();
        await Task.Delay(15000);
        Say("while both ran: " + await SqlAsync("select string_agg(l, ', ') from (select by || ' ' || count(*) l from handled group by by order by 1) x"));
        if (kill) await v8.KillAsync(); else await v8.TermAsync();
        Say($"v8 {(kill ? "killed" : "stopped")}: {await RowsAsync()}");
        await Task.Delay(3000);
        await stop.CancelAsync();
        await load;
        await QuietAsync();
        await Task.Delay(5000);
        await wolverine.TermAsync();
        await ReportAsync("both at once");
        Say("temporary: " + await SqlAsync("select string_agg(l, ', ') from (select by || ' ' || count(*) l from handled where kind = 'temporary' group by by order by 1) x"));
        Say($"poison published {_poison}, in orders_error {await QueueAsync("orders_error")}, in wolverine_dead_letters {await SqlAsync("select count(*) from wolverine.wolverine_dead_letters")}, " +
            $"orders_skipped {await QueueAsync("orders_skipped")}, orders-dead-letters {await QueueAsync("orders-dead-letters")}, orders {await QueueAsync("orders")}, delayed {await DelayedAsync()}");
    }

    // ---- steps

    async Task KillUntilInboxRowsAsync()
    {
        for (var round = 1; round <= 15; round++)
        {
            var v8 = await V8Async(consume: true, send: true);
            await CountIsZeroThreeTimesAsync(requireQueue: round == 1);
            await PublishAsync(300);
            await WorkedAsync(100 + round * 7);
            await v8.KillAsync();
            await Task.Delay(2000);
            Say($"kill {round}: {await RowsAsync()}, queue {await QueueAsync("orders")}");
            if (await SqlAsync("""select count(*) from "OutboxMessage" where "InboxMessageId" is not null""") != "0") return;
        }
        Assert.Fail("no kill left a row");
    }

    async Task CountIsZeroThreeTimesAsync(bool requireQueue = true)
    {
        await UntilAsync("count 0, three times", async () =>
        {
            for (var i = 0; i < 3; i++)
            {
                if (await SqlAsync("""select count(*) from "OutboxMessage" """) != "0" || (requireQueue && await QueueAsync("orders") != 0)) return false;
                await Task.Delay(500);
            }
            return true;
        });
    }

    async Task WorkedAsync(int more)
    {
        var start = int.Parse(await SqlAsync("select count(*) from handled"));
        var watch = Stopwatch.StartNew();
        while (int.Parse(await SqlAsync("select count(*) from handled")) < start + more)
        {
            Assert.True(watch.Elapsed.TotalSeconds < 60, "v8 does not work");
            await Task.Delay(2);
        }
    }

    int _poison;
    async Task PublishAsync(int count, string kind = "order")
    {
        var bus = _otherTeam.Services.GetRequiredService<IBus>();
        var ids = Enumerable.Range(0, count).Select(_ => Guid.NewGuid()).ToList();
        await Task.WhenAll(ids.Select(id => bus.Publish(new OrderPlaced(id, kind))));
        if (kind == "poison") _poison += count; else lock (_published) _published.AddRange(ids);
    }

    /// <summary>Queue, delayed exchange and Wolverine's inbox are empty, three times in a row.</summary>
    async Task QuietAsync()
    {
        var times = 0;
        await UntilAsync("quiet", async () =>
        {
            var inbox = await SqlAsync("select to_regclass('wolverine.wolverine_incoming_envelopes') is not null") == "True"
                ? await SqlAsync("select count(*) from wolverine.wolverine_incoming_envelopes where status <> 'Handled'") : "0";
            times = await QueueAsync("orders") == 0 && await DelayedAsync() == 0 && inbox == "0" ? times + 1 : 0;
            await Task.Delay(700);
            return times == 3;
        }, 120);
    }

    // ---- what is left, what happened

    Task<string> RowsAsync() => SqlAsync("""
        select coalesce(string_agg(l, ', '), 'OutboxMessage 0') from
        (select case when "InboxMessageId" is not null then 'InboxMessageId x' else 'OutboxId x' end || count(*) l from "OutboxMessage" group by "InboxMessageId" is not null) x
        """);

    async Task<List<Guid>> StuckOrdersAsync() =>
        (await SqlAsync("""select string_agg(("Body"::jsonb -> 'message' ->> 'orderId'), ',') from "OutboxMessage" where "InboxMessageId" is not null"""))
        .Split(',').Select(Guid.Parse).ToList();

    async Task ReportAsync(string when, List<Guid>? stuck = null)
    {
        await DrainAsync();
        var handled = new Dictionary<Guid, string>();
        await using (var c = new NpgsqlConnection(_pg.GetConnectionString()))
        {
            await c.OpenAsync();
            await using var q = new NpgsqlCommand("""select order_id, string_agg(by, '+' order by "Id") from handled group by order_id""", c);
            await using var r = await q.ExecuteReaderAsync();
            while (await r.ReadAsync()) handled[r.GetGuid(0)] = r.GetString(1);
        }
        string Group(IEnumerable<string> v) => string.Join(", ", v.GroupBy(x => x).OrderBy(g => g.Key).Select(g => $"{g.Key}: {g.Count()}"));
        string Sent(Guid id) => _confirmed.TryGetValue(id, out var m) ? $"{m.Count}x{(m.Count > 1 ? $" ({m.Distinct().Count()} message ids)" : "")}" : "0x";
        Say($"[{when}] {await RowsAsync()}; {_published.Count} orders");
        Say("  handled by: " + Group(_published.Select(id => handled.GetValueOrDefault(id, "NOBODY"))));
        Say("  event of the v8 handler sent (orders that v8 handled): " + Group(_published.Where(id => handled.GetValueOrDefault(id, "").Contains("v8")).Select(Sent)));
        if (stuck is not null)
            Say($"  the {stuck.Count} orders of the stuck rows: handled by {Group(stuck.Select(id => handled.GetValueOrDefault(id, "NOBODY")))}; event sent {Group(stuck.Select(Sent))}");
    }

    async Task DrainAsync()
    {
        await using var connection = await new ConnectionFactory { Uri = new Uri(_mq.GetConnectionString()) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        while (await channel.BasicGetAsync("confirmations", autoAck: true) is { } m)
        {
            using var json = JsonDocument.Parse(m.Body);
            var id = json.RootElement.GetProperty("message").GetProperty("orderId").GetGuid();
            if (!_confirmed.TryGetValue(id, out var list)) _confirmed[id] = list = [];
            list.Add(json.RootElement.GetProperty("messageId").GetString()!);
        }
    }

    async Task<string> SqlAsync(string sql)
    {
        await using var c = new NpgsqlConnection(_pg.GetConnectionString());
        await c.OpenAsync();
        await using var q = new NpgsqlCommand(sql, c);
        return (await q.ExecuteScalarAsync())?.ToString() ?? "";
    }

    async Task<string> CtlAsync(params string[] a)
    {
        var r = await ((IContainer)_mq).ExecAsync(["rabbitmqctl", .. a]);
        Assert.True(r.ExitCode == 0, r.Stderr);
        return r.Stdout;
    }

    async Task<int> QueueAsync(string name) =>
        (await CtlAsync("list_queues", "--silent", "name", "messages_ready", "messages_unacknowledged")).Split('\n')
        .Select(l => l.Trim().Split('\t')).Where(f => f[0] == name).Sum(f => int.Parse(f[1]) + int.Parse(f[2]));

    async Task<int> DelayedAsync()
    {
        using var http = new HttpClient();
        var user = Uri.UnescapeDataString(new Uri(_mq.GetConnectionString()).UserInfo);
        http.DefaultRequestHeaders.Authorization = new("Basic", Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(user)));
        using var x = JsonDocument.Parse(await http.GetStringAsync($"http://{_mq.Hostname}:{_mq.GetMappedPublicPort(15672)}/api/exchanges/%2F?columns=name,type,messages_delayed"));
        return x.RootElement.EnumerateArray().Where(e => e.GetProperty("type").GetString() == "x-delayed-message")
            .Sum(e => e.TryGetProperty("messages_delayed", out var n) ? n.GetInt32() : 0);
    }

    async Task UntilAsync(string what, Func<Task<bool>> reached, int seconds = 60)
    {
        var watch = Stopwatch.StartNew();
        while (!await reached())
        {
            if (watch.Elapsed.TotalSeconds > seconds)
            {
                foreach (var l in _started.SelectMany(s => s.Lines).Distinct().TakeLast(30)) Say(l);
                Assert.Fail($"not reached in {seconds} s: {what}; {await RowsAsync()}; queue {await QueueAsync("orders")}");
            }
            await Task.Delay(300);
        }
    }

    void Say(string text) => output.WriteLine($"{DateTime.UtcNow:HH:mm:ss} {text}");

    // ---- processes

    Task<Service> V8Async(bool consume, bool send, bool job = false) =>
        StartAsync("v8", _pg.GetConnectionString(), _mq.GetConnectionString(), $"{consume}", $"{send}", $"{job}");
    Task<Service> WolverineAsync() => StartAsync("wolverine", _pg.GetConnectionString(), _mq.GetConnectionString());

    async Task<Service> StartAsync(params string[] arguments)
    {
        var service = new Service(arguments);
        _started.Add(service);
        await service.ReadyAsync();
        return service;
    }

    sealed class Service
    {
        readonly Process _process;
        readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ConcurrentQueue<string> Lines = new();

        public Service(string[] arguments)
        {
            var start = new ProcessStartInfo("dotnet", [typeof(Service).Assembly.Location, .. arguments]) { RedirectStandardOutput = true, RedirectStandardError = true };
            start.Environment["DOTNET_ENVIRONMENT"] = "Development";
            _process = new Process { StartInfo = start, EnableRaisingEvents = true };
            _process.OutputDataReceived += (_, e) => { if (e.Data == "READY") _ready.TrySetResult(); else if (e.Data is not null) Lines.Enqueue(e.Data); };
            _process.ErrorDataReceived += (_, e) => { if (e.Data is not null) Lines.Enqueue(e.Data); };
            _process.Exited += (_, _) => _ready.TrySetException(new Exception("stopped before it was ready: " + string.Join('\n', Lines.TakeLast(20))));
            _process.Start();
            _process.BeginOutputReadLine();
            _process.BeginErrorReadLine();
        }

        public Task ReadyAsync() => _ready.Task.WaitAsync(TimeSpan.FromSeconds(90));
        public async Task KillAsync() { if (!_process.HasExited) _process.Kill(); await _process.WaitForExitAsync(); }   // SIGKILL
        public async Task<(int, double)> TermAsync()
        {
            var watch = Stopwatch.StartNew();
            Process.Start("kill", ["-TERM", $"{_process.Id}"])!.WaitForExit();
            await _process.WaitForExitAsync();
            return (_process.ExitCode, watch.Elapsed.TotalSeconds);
        }
    }

    public async Task InitializeAsync()
    {
        const string plugin = "rabbitmq_delayed_message_exchange-4.1.0.ez";
        using var http = new HttpClient();
        var bytes = await http.GetByteArrayAsync($"https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/{plugin}");
        Assert.Equal("567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87", Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(bytes)));
        _mq = new RabbitMqBuilder("rabbitmq:4.1-management-alpine").WithPortBinding(15672, true)
            .WithResourceMapping(bytes, $"/opt/rabbitmq/plugins/{plugin}")
            .WithResourceMapping("[rabbitmq_management,rabbitmq_delayed_message_exchange]."u8.ToArray(), "/etc/rabbitmq/enabled_plugins").Build();
        _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await Task.WhenAll(_mq.StartAsync(), _pg.StartAsync());

        _otherTeam = V8.Build(_pg.GetConnectionString(), _mq.GetConnectionString(), consume: false, sendOutbox: false, job: false);
        using (var scope = _otherTeam.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<OrdersDb>().Database.EnsureCreatedAsync();
        await _otherTeam.StartAsync();

        await using var connection = await new ConnectionFactory { Uri = new Uri(_mq.GetConnectionString()) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.ExchangeDeclareAsync("Shop:OrderConfirmed", "fanout", durable: true, autoDelete: false);
        await channel.QueueDeclareAsync("confirmations", durable: true, exclusive: false, autoDelete: false);
        await channel.QueueBindAsync("confirmations", "Shop:OrderConfirmed", "");
    }

    public async Task DisposeAsync()
    {
        foreach (var s in _started) await s.KillAsync();
        await _otherTeam.StopAsync();
        _otherTeam.Dispose();
        await _mq.DisposeAsync();
        await _pg.DisposeAsync();
    }
}
