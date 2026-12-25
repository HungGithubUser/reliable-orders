using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// MassTransit 8.5.13, EF Core inbox, RabbitMQ 4.1, PostgreSQL 17. New containers for every run.
//
// Test 1: two hosts on one database. The worker has the consumer and a DuplicateDetectionWindow of 1 hour. The publish-only
// host has no consumer, uses the bus outbox, and differs per case:
//  - ShortWindowInPublisher: window 5 s;
//  - SameWindowInBoth: window 1 hour;
//  - CleanupDisabledInPublisher: window 5 s, plus DisableInboxCleanupService().
// The message is published through the bus outbox, and again with the same MessageId 15 s after its Delivered time.
//
// Test 2: a consumer that makes an outside call (a counter), writes a row, publishes an event, saves, and then throws.
public sealed class InboxClaimsTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();

    public Task InitializeAsync() => Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
    public async Task DisposeAsync() { await _postgres.DisposeAsync(); await _rabbit.DisposeAsync(); }

    public record ShipOrder(Guid OrderId);
    public record OrderShipped(Guid OrderId);

    public sealed class Shipment
    {
        public long Id { get; set; }
        public Guid OrderId { get; set; }
        public Guid MessageId { get; set; }
    }

    public sealed class InboxDb(DbContextOptions<InboxDb> options) : DbContext(options)
    {
        public DbSet<Shipment> Shipments => Set<Shipment>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddInboxStateEntity();
            modelBuilder.AddOutboxMessageEntity();
            modelBuilder.AddOutboxStateEntity();
        }
    }

    static readonly TimeSpan LongWindow = TimeSpan.FromHours(1);
    static readonly TimeSpan ShortWindow = TimeSpan.FromSeconds(5);
    static readonly TimeSpan SecondCopyAfter = TimeSpan.FromSeconds(15);   // counted from the Delivered time, the same in every case
    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    static Stopwatch Clock = Stopwatch.StartNew();
    static int _outsideCalls, _shippedEvents, _receivesOk, _brokerDeliveries, _failFirst;
    static readonly ConcurrentQueue<string> Timeline = new();
    static readonly ConcurrentQueue<Guid?> Deliveries = new();             // MessageId of each pass over the inbox: UseMessageRetry repeats it
    static readonly ConcurrentQueue<int> RowsSeenInTransaction = new();

    static void Note(string what) => Timeline.Enqueue($"{Clock.Elapsed.TotalSeconds:0.00}s {what}");
    static string Short(Guid? id) => id?.ToString()[^8..] ?? "null";

    public sealed class ShipOrderConsumer(InboxDb db) : IConsumer<ShipOrder>
    {
        public async Task Consume(ConsumeContext<ShipOrder> context)
        {
            var call = Interlocked.Increment(ref _outsideCalls);           // the outside call: not in the transaction
            Note($"outside call {call} (msg {Short(context.MessageId)}, retry attempt {context.GetRetryAttempt()})");
            db.Shipments.Add(new Shipment { OrderId = context.Message.OrderId, MessageId = context.MessageId!.Value });
            await context.Publish(new OrderShipped(context.Message.OrderId));
            await db.SaveChangesAsync(context.CancellationToken);
            RowsSeenInTransaction.Enqueue(await db.Shipments.CountAsync(s => s.OrderId == context.Message.OrderId, context.CancellationToken));
            if (call <= _failFirst) throw new InvalidOperationException($"test: call {call} fails after the save");
        }
    }

    public sealed class OrderShippedCounter : IConsumer<OrderShipped>
    {
        public Task Consume(ConsumeContext<OrderShipped> context) { Interlocked.Increment(ref _shippedEvents); return Task.CompletedTask; }
    }

    sealed class DeliveryRecorder : IFilter<ConsumeContext>                // outside the inbox, inside the retry
    {
        public Task Send(ConsumeContext context, IPipe<ConsumeContext> next)
        {
            Deliveries.Enqueue(context.MessageId);
            Note($"pass (msg {Short(context.MessageId)})");
            return next.Send(context);
        }
        public void Probe(ProbeContext context) { }
    }

    sealed class ReceiveCounter : IReceiveObserver
    {
        public Task PreReceive(ReceiveContext context)                      // once per delivery from the broker, outside the retry
        {
            if (context.InputAddress.AbsolutePath.EndsWith("/ship-order")) { Interlocked.Increment(ref _brokerDeliveries); Note("broker delivery"); }
            return Task.CompletedTask;
        }
        public Task PostReceive(ReceiveContext context)
        {
            if (context.InputAddress.AbsolutePath.EndsWith("/ship-order")) { Interlocked.Increment(ref _receivesOk); Note("receive finished"); }
            return Task.CompletedTask;
        }
        public Task ReceiveFault(ReceiveContext context, Exception exception) => Task.CompletedTask;
        public Task PostConsume<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType) where T : class => Task.CompletedTask;
        public Task ConsumeFault<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType, Exception exception) where T : class => Task.CompletedTask;
    }

    // One per host, so every log line can be put down to the host that wrote it.
    sealed class HostLog(string host) : ILoggerProvider
    {
        public int Sweeps;                                                 // DELETE commands on InboxState, whether or not they found a row
        public readonly ConcurrentQueue<string> Removed = new();           // InboxCleanupService's own "Outbox Removed ..." lines
        public readonly ConcurrentQueue<string> Retries = new(), Faults = new();
        public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);
        public void Dispose() { }

        sealed class Logger(HostLog log, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel level, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                var m = formatter(state, exception);
                if (category == "Microsoft.EntityFrameworkCore.Database.Command" && eventId.Name?.EndsWith("CommandExecuted") == true && m.Contains("DELETE FROM \"InboxState\""))
                    Interlocked.Increment(ref log.Sweeps);
                if (m.Contains("expired inbox messages")) { log.Removed.Enqueue(m); Note($"[{log.Name}] {level}: {m}"); }
                if (m.StartsWith("R-RETRY")) log.Retries.Enqueue(m.Split('\n')[0]);
                if (m.StartsWith("R-FAULT")) log.Faults.Enqueue(m.Split('\n')[0]);
            }
        }
        string Name => host;
    }

    IHost Build(HostLog log, Action<IBusRegistrationConfigurator> configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders().SetMinimumLevel(LogLevel.Debug).AddProvider(log);
        builder.Services.AddOptions<MassTransitHostOptions>().Configure(o => { o.WaitUntilStarted = true; o.StartTimeout = Timeout; });
        builder.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(_postgres.GetConnectionString()));
        builder.Services.AddMassTransit(configure);
        return builder.Build();
    }

    IHost BuildWorker(HostLog log, Action<IEntityFrameworkOutboxConfigurator> outbox, Action<IReceiveEndpointConfigurator>? endpoint = null) => Build(log, x =>
    {
        x.AddConsumer<ShipOrderConsumer>();
        x.AddConsumer<OrderShippedCounter>();
        x.AddEntityFrameworkOutbox<InboxDb>(o => { o.UsePostgres(); outbox(o); });
        x.UsingRabbitMq((context, cfg) =>
        {
            cfg.Host(new Uri(_rabbit.GetConnectionString()));
            cfg.ConnectReceiveObserver(new ReceiveCounter());
            cfg.ReceiveEndpoint("ship-order", e =>
            {
                e.UseFilter(new DeliveryRecorder());
                endpoint?.Invoke(e);
                e.UseEntityFrameworkOutbox<InboxDb>(context);
                e.ConfigureConsumer<ShipOrderConsumer>(context);
            });
            cfg.ReceiveEndpoint("order-shipped", e => e.ConfigureConsumer<OrderShippedCounter>(context));
        });
    });

    IHost BuildPublisher(HostLog log, Action<IEntityFrameworkOutboxConfigurator> outbox) => Build(log, x =>
    {
        x.AddEntityFrameworkOutbox<InboxDb>(o => { o.UsePostgres(); outbox(o); o.UseBusOutbox(); });
        x.UsingRabbitMq((_, cfg) => cfg.Host(new Uri(_rabbit.GetConnectionString())));
    });

    // A context of the test's own, so its queries are not in either host's log.
    async Task<T> InDb<T>(Func<InboxDb, Task<T>> query)
    {
        await using var db = new InboxDb(new DbContextOptionsBuilder<InboxDb>().UseNpgsql(_postgres.GetConnectionString()).Options);
        return await query(db);
    }

    Task<List<InboxState>> Inbox() => InDb(db => db.Set<InboxState>().AsNoTracking().OrderBy(s => s.Id).ToListAsync());

    static string Show(List<InboxState> rows) => rows.Count + string.Concat(rows.Select(s =>
        $" [msg {Short(s.MessageId)} ReceiveCount={s.ReceiveCount} Consumed={(s.Consumed is null ? "null" : "set")} Delivered={(s.Delivered is null ? "null" : "set")}]"));

    static async Task WaitUntil(Func<Task<bool>> condition, string what)
    {
        var sw = Stopwatch.StartNew();
        while (!await condition())
        {
            if (sw.Elapsed > Timeout) throw new TimeoutException($"Timed out waiting for: {what}. Timeline: {string.Join("; ", Timeline)}");
            await Task.Delay(100);
        }
    }
    static Task WaitUntil(Func<bool> condition, string what) => WaitUntil(() => Task.FromResult(condition()), what);

    async Task<Dictionary<string, int>> Queues()
    {
        var r = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", "list_queues", "name", "messages"]);
        Assert.Equal(0, r.ExitCode);
        return r.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(l => l.Split('\t')).ToDictionary(p => p[0], p => int.Parse(p[1]));
    }

    static void Reset(int failFirst)
    {
        _outsideCalls = _shippedEvents = _receivesOk = _brokerDeliveries = 0;
        _failFirst = failFirst;
        Timeline.Clear(); Deliveries.Clear(); RowsSeenInTransaction.Clear();
        Clock = Stopwatch.StartNew();
    }

    public enum Case { ShortWindowInPublisher, SameWindowInBoth, CleanupDisabledInPublisher }

    public static TheoryData<Case, int> WindowRuns()
    {
        var data = new TheoryData<Case, int>();
        foreach (var c in Enum.GetValues<Case>()) for (var run = 1; run <= 5; run++) data.Add(c, run);
        return data;
    }

    [Theory, MemberData(nameof(WindowRuns))]
    public async Task Two_hosts_one_InboxState_table(Case scenario, int run)
    {
        Reset(failFirst: 0);
        HostLog workerLog = new("worker"), publisherLog = new("publisher");
        using var worker = BuildWorker(workerLog, o => { o.DuplicateDetectionWindow = LongWindow; o.QueryDelay = TimeSpan.FromSeconds(1); });
        using var publisher = BuildPublisher(publisherLog, o =>
        {
            o.DuplicateDetectionWindow = scenario == Case.SameWindowInBoth ? LongWindow : ShortWindow;
            o.QueryDelay = TimeSpan.FromSeconds(1);
            if (scenario == Case.CleanupDisabledInPublisher) o.DisableInboxCleanupService();
        });
        using var untouched = BuildPublisher(new HostLog("defaults"), _ => { });   // never started: only shows the default options
        var defaults = untouched.Services.GetRequiredService<IOptions<InboxCleanupServiceOptions<InboxDb>>>().Value;
        await InDb(db => db.Database.EnsureCreatedAsync());
        await worker.StartAsync();
        await publisher.StartAsync();

        var orderId = Guid.NewGuid();
        var messageId = NewId.NextGuid();
        async Task Publish(int copy)
        {
            Note($"publish copy {copy} (msg {Short(messageId)})");
            using var scope = publisher.Services.CreateScope();
            await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new ShipOrder(orderId), c => c.MessageId = messageId);
            await scope.ServiceProvider.GetRequiredService<InboxDb>().SaveChangesAsync();
        }

        Clock.Restart();
        await Publish(1);
        await WaitUntil(() => _receivesOk >= 1 && _shippedEvents >= 1, "copy 1 handled");
        var before = await Inbox();
        var delivered = Assert.Single(before).Delivered!.Value;
        var callsBefore = _outsideCalls;
        Note("InboxState row is there, Delivered is set");

        double? goneAfter = null;
        while (DateTime.UtcNow - delivered < SecondCopyAfter)
        {
            if (goneAfter is null && (await Inbox()).Count == 0)
            {
                goneAfter = (DateTime.UtcNow - delivered).TotalSeconds;
                Note("InboxState row is gone");
            }
            await Task.Delay(100);
        }
        var atSecondCopy = await Inbox();
        int workerSweeps = workerLog.Sweeps, publisherSweeps = publisherLog.Sweeps;

        await Publish(2);
        await WaitUntil(() => _receivesOk >= 2, "copy 2 finished");
        var afterSecondCopy = await Inbox();                                       // read before a cleanup can remove a new row
        await Task.Delay(TimeSpan.FromSeconds(2));
        await WaitUntil(async () => (await Queues())["ship-order"] == 0, "ship-order empty");
        var shipments = await InDb(db => db.Shipments.AsNoTracking().Where(s => s.OrderId == orderId).ToListAsync());
        var errors = (await Queues()).GetValueOrDefault("ship-order_error");
        await publisher.StopAsync();
        await worker.StopAsync();

        output.WriteLine($"RESULT {scenario} run {run}: row {(goneAfter is { } g ? $"gone {g:0.0} s after Delivered" : "kept")}, broker deliveries {_brokerDeliveries}, consumer calls {_outsideCalls}, Shipment rows {shipments.Count}, events {_shippedEvents}, " +
            $"sweeps before copy 2: worker {workerSweeps}, publisher {publisherSweeps}; 'Removed' lines: worker {workerLog.Removed.Count}, publisher {publisherLog.Removed.Count}");
        output.WriteLine($"  InboxState after copy 1:      {Show(before)}, consumer calls {callsBefore}");
        output.WriteLine($"  InboxState just before copy 2: {Show(atSecondCopy)}");
        output.WriteLine($"  InboxState just after copy 2:  {Show(afterSecondCopy)}");
        output.WriteLine($"  Shipment MessageIds:          {string.Join(", ", shipments.Select(s => Short(s.MessageId)))}; error queue {errors}");
        output.WriteLine($"  defaults with nothing set:    window {defaults.DuplicateDetectionWindow}, QueryDelay {defaults.QueryDelay}");
        output.WriteLine($"  timeline: {string.Join("; ", Timeline)}");

        Assert.Equal(TimeSpan.FromMinutes(30), defaults.DuplicateDetectionWindow);
        Assert.Equal(2, _brokerDeliveries);
        Assert.Equal(new Guid?[] { messageId, messageId }, Deliveries.ToArray());
        Assert.Equal(1, callsBefore);
        Assert.Equal(0, errors);
        Assert.True(workerSweeps >= 5);
        Assert.Empty(workerLog.Removed);
        if (scenario == Case.CleanupDisabledInPublisher) Assert.Equal(0, publisherSweeps); else Assert.True(publisherSweeps >= 5);
        if (scenario == Case.ShortWindowInPublisher)
        {
            Assert.True(goneAfter >= ShortWindow.TotalSeconds);
            Assert.Empty(atSecondCopy);
            Assert.NotEmpty(publisherLog.Removed);
            Assert.Equal(2, _outsideCalls);
            Assert.Equal(2, shipments.Count);
            Assert.Equal(2, _shippedEvents);
        }
        else
        {
            Assert.Null(goneAfter);
            Assert.Single(atSecondCopy);
            Assert.Empty(publisherLog.Removed);
            Assert.Equal(1, _outsideCalls);
            Assert.Single(shipments);
            Assert.Equal(1, _shippedEvents);
        }
    }

    public enum Failing { AlwaysNoRetry, AlwaysWithRetry, TwiceWithRetry }

    public static TheoryData<Failing, int> RetryRuns()
    {
        var data = new TheoryData<Failing, int>();
        foreach (var c in Enum.GetValues<Failing>()) for (var run = 1; run <= 5; run++) data.Add(c, run);
        return data;
    }

    [Theory, MemberData(nameof(RetryRuns))]
    public async Task Consumer_throws_after_an_outside_call(Failing scenario, int run)
    {
        Reset(failFirst: scenario == Failing.TwiceWithRetry ? 2 : int.MaxValue);
        var log = new HostLog("worker");
        using var worker = BuildWorker(log, _ => { }, e =>
        {
            if (scenario != Failing.AlwaysNoRetry) e.UseMessageRetry(r => r.Interval(5, TimeSpan.FromMilliseconds(500)));
        });
        await InDb(db => db.Database.EnsureCreatedAsync());
        await worker.StartAsync();

        var orderId = Guid.NewGuid();
        Clock.Restart();
        Note("publish");
        await worker.Services.GetRequiredService<IBus>().Publish(new ShipOrder(orderId));
        var succeeds = scenario == Failing.TwiceWithRetry;
        if (succeeds) await WaitUntil(() => _receivesOk >= 1 && _shippedEvents >= 1, "third call committed");
        else await WaitUntil(async () => (await Queues()).GetValueOrDefault("ship-order_error") == 1, "message in ship-order_error");
        await Task.Delay(TimeSpan.FromSeconds(3));                                 // six times the retry interval: a late call or event would show

        var rows = await InDb(db => db.Shipments.CountAsync());
        // A sequence is not rolled back, so it counts the inserts that PostgreSQL really ran.
        var inserts = await InDb(db => db.Database.SqlQueryRaw<long>("select last_value as \"Value\" from \"Shipments_Id_seq\"").SingleAsync());
        var outboxMessages = await InDb(db => db.Set<OutboxMessage>().CountAsync());
        var inbox = await Inbox();
        var queues = await Queues();
        await worker.StopAsync();

        output.WriteLine($"RESULT {scenario} run {run}: broker deliveries {_brokerDeliveries}, passes {Deliveries.Count}, outside calls {_outsideCalls}, inserts run {inserts}, Shipment rows left {rows}, events {_shippedEvents}, " +
            $"OutboxMessage rows {outboxMessages}, R-RETRY lines {log.Retries.Count}, R-FAULT lines {log.Faults.Count}, error queue {queues.GetValueOrDefault("ship-order_error")}");
        output.WriteLine($"  rows each call saw in its own transaction: {string.Join(", ", RowsSeenInTransaction)}");
        output.WriteLine($"  InboxState: {Show(inbox)}");
        output.WriteLine($"  first R-RETRY: {log.Retries.FirstOrDefault()}");
        output.WriteLine($"  timeline: {string.Join("; ", Timeline)}");

        var calls = scenario switch { Failing.AlwaysNoRetry => 1, Failing.AlwaysWithRetry => 6, _ => 3 };
        Assert.Equal(1, _brokerDeliveries);
        Assert.Equal(calls, Deliveries.Count);
        Assert.Equal(calls, _outsideCalls);
        Assert.Equal(calls, inserts);
        Assert.Equal(Enumerable.Repeat(1, calls), RowsSeenInTransaction);          // each call saw its own row, and none from the calls before
        Assert.Equal(succeeds ? 1 : 0, rows);
        Assert.Equal(succeeds ? 1 : 0, _shippedEvents);
        Assert.Equal(0, outboxMessages);
        Assert.Equal(0, queues["ship-order"]);
        Assert.Equal(succeeds ? 0 : 1, queues.GetValueOrDefault("ship-order_error"));
    }
}
