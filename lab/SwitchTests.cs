using System.Collections.Concurrent;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NewService;
using Npgsql;
using OldService;
using RabbitMQ.Client;
using Shop;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

public sealed class Logs : ILoggerProvider, ILogger
{
    public readonly ConcurrentQueue<string> Lines = new();
    public ILogger CreateLogger(string c) => this;
    public IDisposable? BeginScope<T>(T s) where T : notnull => null;
    public bool IsEnabled(LogLevel l) => l is >= LogLevel.Warning and < LogLevel.None;
    public void Log<T>(LogLevel l, EventId e, T s, Exception? x, Func<T, Exception?, string> f)
    { if (IsEnabled(l)) Lines.Enqueue($"{l}: {f(s, x).Split('\n')[0]} {x?.GetType().Name} {x?.Message.Split('\n')[0]}"); }
    public void Dispose() { }
}

// What happens to the messages that MassTransit v8 leaves behind when another library takes over the queue and the database.
public sealed class SwitchTests(ITestOutputHelper output) : IAsyncLifetime
{
    static readonly TimeSpan Delay = TimeSpan.FromSeconds(25);
    PostgreSqlContainer _pg = null!; RabbitMqContainer _mq = null!; HttpClient _api = null!;
    string Pg => _pg.GetConnectionString(); string Amqp => _mq.GetConnectionString();
    readonly Logs _logs = new();
    readonly List<Guid> _queued = [], _outbox = []; Guid _done, _delayed, _error;

    public async Task InitializeAsync()
    {
        using var http = new HttpClient();
        var plugin = await http.GetByteArrayAsync("https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/rabbitmq_delayed_message_exchange-4.1.0.ez");
        Assert.Equal("567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87", Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(plugin)));
        _mq = new RabbitMqBuilder("rabbitmq:4.1-management-alpine").WithPortBinding(15672, true)
            .WithResourceMapping(plugin, "/opt/rabbitmq/plugins/rabbitmq_delayed_message_exchange-4.1.0.ez")
            .WithResourceMapping(Encoding.ASCII.GetBytes("[rabbitmq_management,rabbitmq_delayed_message_exchange]."), "/etc/rabbitmq/enabled_plugins").Build();
        _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await Task.WhenAll(_mq.StartAsync(), _pg.StartAsync());
        _api = new HttpClient { BaseAddress = new Uri($"http://{_mq.Hostname}:{_mq.GetMappedPublicPort(15672)}/api/") };
        _api.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.ASCII.GetBytes(new Uri(Amqp).UserInfo)));
        await LeaveBehind();
    }

    public async Task DisposeAsync() { foreach (var h in _old) h.Dispose(); await _mq.DisposeAsync(); await _pg.DisposeAsync(); }

    // MassTransit keeps the logger factory of the last host in a static field, so stopped hosts are disposed at the end only.
    readonly List<IHost> _old = [];
    IHost? Old(bool consume, bool sendOutbox) { var h = V8.Build(Pg, Amqp, consume, sendOutbox, Delay, _logs); _old.Add(h); return h; }
    void Say(string s) => output.WriteLine($"{DateTime.UtcNow:HH:mm:ss} {s}");

    // Phase 1: v8 works, then stops and leaves work behind.
    async Task LeaveBehind()
    {
        OrderPlacedV8.Bug = true;
        Guid doneMessageId = Guid.NewGuid();
        _done = Guid.NewGuid(); _delayed = Guid.NewGuid(); _error = Guid.NewGuid();
        for (var old = Old(consume: true, sendOutbox: false); old != null; old = null)
        {
            using (var s = old.Services.CreateScope()) await s.ServiceProvider.GetRequiredService<OrdersDb>().Database.EnsureCreatedAsync();
            await old.StartAsync();
            var bus = old.Services.GetRequiredService<IBus>();
            await bus.Publish(new OrderPlaced(_done, "done"), c => c.MessageId = doneMessageId);
            await bus.Publish(new OrderPlaced(_error, "error"));
            await Until("one handled, one in _error", 60, async () => await Count("select count(*) from handled") == 1 && await Depth("orders_error") == 1);
            for (var i = 0; i < 3; i++)          // order and event in one transaction; nobody sends the rows
            {
                using var s = old.Services.CreateScope();
                var db = s.ServiceProvider.GetRequiredService<OrdersDb>();
                var id = Guid.NewGuid(); _outbox.Add(id);
                db.Orders.Add(new Order { Id = id, Kind = "outbox" });
                await s.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(id, "outbox"));
                await db.SaveChangesAsync();
            }
            await bus.Publish(new OrderPlaced(_delayed, "delayed"));
            await Until("one delayed", 20, async () => await Delayed() == 1);
            await old.StopAsync();
        }
        for (var publisher = Old(consume: false, sendOutbox: false); publisher != null; publisher = null)
        {
            await publisher.StartAsync();
            var bus = publisher.Services.GetRequiredService<IBus>();
            for (var i = 0; i < 3; i++) { var id = Guid.NewGuid(); _queued.Add(id); await bus.Publish(new OrderPlaced(id, "queued")); }
            await bus.Publish(new OrderPlaced(_done, "done"), c => c.MessageId = doneMessageId);   // a second copy of the handled message
            await publisher.StopAsync();
        }
        await Until("queue 4", 10, async () => await Depth("orders") == 4);
        OrderPlacedV8.Bug = false;                // the fault is fixed from here on
        Say("LEFT BEHIND  " + await State());
        Assert.Equal(1, await Delayed()); Assert.Equal(3, await Rows()); Assert.Equal(1, await Depth("orders_error"));
        Say("QUEUE ARGS   " + await QueueArgs()); Say("TABLES       " + await Tables());
        _logs.Lines.Clear();
    }

    [Fact] public async Task C0_control_v8_starts_again()
    {
        var old = Old(true, true)!;
        await old.StartAsync(); await Wait(45); await old.StopAsync();
        await Report("C0");
        await Expect(queued: 3, done: 1, outbox: 3, delayed: 1, error: 0);
        Assert.Equal(0, await Rows()); Assert.Equal(1, await Depth("orders_error"));
    }

    [Fact] public async Task W1_wolverine_default_dead_letter_queue()
    {
        Assert.False(await RunNew(Setup.DefaultDeadLetterQueue, 45));
        await Report("W1");
        await Expect(queued: 0, done: 1, outbox: 0, delayed: 0, error: 0);
        Assert.Equal(5, await Depth("orders")); Assert.Equal(3, await Rows()); Assert.Equal(1, await Depth("orders_error"));
    }

    [Fact] public async Task W3_wolverine_without_interop()
    {
        Assert.True(await RunNew(Setup.NoInterop, 45));
        await Report("W3");
        await Expect(queued: 0, done: 1, outbox: 0, delayed: 0, error: 0);
        // the handler ran for all five, with an empty message
        Assert.Equal(5, await Count($"select count(*) from handled where order_id = '{Guid.Empty}' and kind = '(null)' and by = 'wolverine'"));
        Assert.Equal(0, await Depth("orders")); Assert.Equal(3, await Rows()); Assert.Equal(1, await Depth("orders_error"));
    }

    [Fact] public async Task W2_wolverine_with_interop_then_repair()
    {
        using var next = New.Build(Pg, Amqp, Setup.Interop, _logs);
        await next.StartAsync(); await Wait(45);
        await Report("W2");
        foreach (var t in new[] { "OutboxMessage", "InboxState", "wolverine_outgoing_envelopes", "wolverine_incoming_envelopes" })
            Say($"COLUMNS {t}: " + await Text($"select string_agg(column_name, ', ' order by ordinal_position) from information_schema.columns where table_name = '{t}'"));
        await Expect(queued: 3, done: 2, outbox: 0, delayed: 1, error: 0);
        Assert.Equal(3, await Rows()); Assert.Equal(1, await Depth("orders_error"));

        for (var sender = Old(consume: false, sendOutbox: true); sender != null; sender = null)   // v8 only as sender of the old rows
        { await sender.StartAsync(); await Until("outbox rows 0", 30, async () => await Rows() == 0); await Wait(5); await sender.StopAsync(); }
        await Report("W2 + v8 as sender only");
        await Expect(queued: 3, done: 2, outbox: 3, delayed: 1, error: 0);

        await MoveErrorBack(); await Wait(5);
        await Report("W2 + _error moved back");
        await Expect(queued: 3, done: 2, outbox: 3, delayed: 1, error: 1);
        await next.StopAsync();
    }

    [Fact] public async Task S_safe_order()
    {
        // 1 publishers are stopped. 2 v8 keeps running, with its delivery service.
        for (var old = Old(true, true)!; old != null; old = null)
        {
            await old.StartAsync();
            await Until("queue 0 and outbox 0", 40, async () => await Depth("orders") == 0 && await Rows() == 0);
            Say("QUEUE EMPTY  " + await State());
            var delayedAtQueueZero = await Delayed();
            await MoveErrorBack();
            // 3 check all four places, three times in a row
            var ok = 0;
            await Until("all four empty, 3 times", 60, async () =>
            { ok = await Depth("orders") + await Unacked() + await Delayed() + await Rows() + await Depth("orders_error") == 0 ? ok + 1 : 0; await Task.Delay(1000); return ok == 3; });
            Say($"DRAINED      delayed when the queue first read 0: {delayedAtQueueZero}; now " + await State());
            Assert.Equal(1, delayedAtQueueZero);
            await old.StopAsync();
        }
        // 4 switch, then new traffic from a publisher that is still on v8
        using var next = New.Build(Pg, Amqp, Setup.Interop, _logs);
        await next.StartAsync();
        var fresh = Guid.NewGuid();
        for (var publisher = Old(false, false); publisher != null; publisher = null) { await publisher.StartAsync(); await publisher.Services.GetRequiredService<IBus>().Publish(new OrderPlaced(fresh, "fresh")); await publisher.StopAsync(); }
        await Wait(30);
        await Report("S");
        await Expect(queued: 3, done: 1, outbox: 3, delayed: 1, error: 1);
        Assert.Equal(1, await Count("select count(*) from handled where kind = 'fresh' and by = 'wolverine'"));
        Assert.Equal(1, await Count("select count(*) from handled where by = 'wolverine'"));
        await next.StopAsync();
    }

    async Task<bool> RunNew(Setup setup, int seconds)
    {
        using var next = New.Build(Pg, Amqp, setup, _logs);
        try { await next.StartAsync(); Say("Wolverine started"); await Wait(seconds); await next.StopAsync(); return true; }
        catch (Exception e) { Say($"Wolverine did not start: {e.GetType().Name}: {e.Message.Split('\n')[0]}"); await Wait(seconds); return false; }
    }

    async Task MoveErrorBack()
    {
        await using var c = await new ConnectionFactory { Uri = new Uri(Amqp) }.CreateConnectionAsync();
        await using var ch = await c.CreateChannelAsync(new CreateChannelOptions(true, true));
        var m = await ch.BasicGetAsync("orders_error", false); Assert.NotNull(m);
        await ch.BasicPublishAsync("", "orders", true, new BasicProperties(m.BasicProperties), m.Body);
        await ch.BasicAckAsync(m.DeliveryTag, false);
    }

    async Task Expect(int queued, int done, int outbox, int delayed, int error)
    {
        Assert.Equal(queued, await Times(_queued)); Assert.Equal(done, await Times([_done])); Assert.Equal(outbox, await Times(_outbox));
        Assert.Equal(delayed, await Times([_delayed])); Assert.Equal(error, await Times([_error]));
        // more than once is a duplicate, except for the copy
        Assert.Equal(0, await Count("select count(*) from (select 1 from handled where kind not in ('done', '(null)') group by order_id having count(*) > 1) d"));
    }
    async Task<int> Times(IEnumerable<Guid> ids) => (int)await Count($"select count(*) from handled where order_id in ({string.Join(",", ids.Select(i => $"'{i}'"))})");

    async Task Report(string name)
    {
        Say($"RESULT {name}: " + await Text("select coalesce(string_agg(t, ', '), 'nothing handled') from (select kind || ' by ' || by || ' x' || count(*) t from handled group by kind, by order by 1) q"));
        Say($"STATE  {name}: " + await State());
        Say($"TABLES {name}: " + await Tables());
        if (await Count("select count(*) from information_schema.tables where table_schema='wolverine' and table_name='wolverine_dead_letters'") > 0)
            Say($"WOLVERINE DEAD LETTERS {name}: " + await Text("select count(*) || ' ' || coalesce(string_agg(distinct exception_type || ': ' || left(exception_message, 160), ' | '), '') from wolverine.wolverine_dead_letters")
                + "; incoming " + await Text("select coalesce(string_agg(s, ', '), 'none') from (select status || ' ' || count(*) s from wolverine.wolverine_incoming_envelopes group by status) q"));
        foreach (var g in _logs.Lines.GroupBy(l => l.Length > 260 ? l[..260] : l).Take(8)) Say($"LOG {name} x{g.Count()}: {g.Key}");
        _logs.Lines.Clear();
    }

    static Task Wait(int seconds) => Task.Delay(TimeSpan.FromSeconds(seconds));
    async Task Until(string what, int seconds, Func<Task<bool>> ok)
    {
        var end = DateTime.UtcNow.AddSeconds(seconds);
        while (!await ok()) { if (DateTime.UtcNow > end) { await Report("TIMEOUT"); Assert.Fail($"not reached in {seconds} s: {what}"); } await Task.Delay(300); }
    }
    async Task<string> State() => $"queue {await Depth("orders")}, delayed {await Delayed()}, outbox rows {await Rows()}, _error {await Depth("orders_error")}, _skipped {await Depth("orders_skipped")}";
    Task<long> Rows() => Count("select count(*) from \"OutboxMessage\"");
    async Task<string> Text(string sql)
    { await using var c = new NpgsqlConnection(Pg); await c.OpenAsync(); await using var k = new NpgsqlCommand(sql, c); return (await k.ExecuteScalarAsync())?.ToString() ?? ""; }
    async Task<long> Count(string sql) => long.Parse(await Text(sql));
    Task<string> Tables() => Text("select string_agg(table_schema || '.' || table_name, ', ' order by table_schema, table_name) from information_schema.tables where table_schema in ('public', 'wolverine')");
    async Task<long> Depth(string queue)
    {
        await using var c = await new ConnectionFactory { Uri = new Uri(Amqp) }.CreateConnectionAsync();
        await using var ch = await c.CreateChannelAsync();
        try { return (await ch.QueueDeclarePassiveAsync(queue)).MessageCount; }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException) { return 0; }   // no such queue
    }
    async Task<long> Unacked()
    { using var d = JsonDocument.Parse(await _api.GetStringAsync("queues/%2F/orders")); return d.RootElement.TryGetProperty("messages_unacknowledged", out var v) ? v.GetInt64() : 0; }
    // The plugin reports the number of waiting messages on the exchange.
    async Task<long> Delayed()
    {
        using var d = JsonDocument.Parse(await _api.GetStringAsync("exchanges/%2F"));
        return d.RootElement.EnumerateArray().Where(e => e.GetProperty("type").GetString() == "x-delayed-message").Sum(e => e.TryGetProperty("messages_delayed", out var v) ? v.GetInt64() : 0);
    }
    async Task<string> QueueArgs()
    { using var d = JsonDocument.Parse(await _api.GetStringAsync("queues/%2F")); return string.Join("; ", d.RootElement.EnumerateArray().Select(q => q.GetProperty("name").GetString() + " " + q.GetProperty("arguments"))); }
}
