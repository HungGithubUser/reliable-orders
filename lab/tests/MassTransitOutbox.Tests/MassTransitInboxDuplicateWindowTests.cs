using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// What does MassTransit 8.5.13's Entity Framework Core inbox (AddEntityFrameworkOutbox + UseEntityFrameworkOutbox on the
// receive endpoint) catch, on a real RabbitMQ 4.1 and PostgreSQL 17? One consumer, ShipOrder -> one Shipment row written
// through the same DbContext, one OrderShipped published through the outbox, and one "email" (a static counter outside the
// transaction). A second endpoint, without the outbox, counts the OrderShipped events. Four cases:
//  - SameMessageIdThreeTimes: the same ShipOrder is published three times with the same MessageId, inside the window;
//  - BrokerRedeliveryAfterCommit: after the inbox transaction commits and before the ack, the test closes every
//    connection with rabbitmqctl, so the ack is lost and the broker redelivers the message;
//  - SameMessageIdAfterWindow: DuplicateDetectionWindow = 3 s and QueryDelay = 1 s; the same MessageId is published again
//    once the InboxCleanupService has deleted its InboxState row;
//  - NewMessageIdSameOrder: the same order is published again with a new MessageId, as an application-level retry would.
public sealed class MassTransitInboxDuplicateWindowTests(ITestOutputHelper output) : IAsyncLifetime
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

    static Stopwatch Clock = Stopwatch.StartNew();
    static int _consumerCalls;                                           // also stands in for an email: outside the transaction
    static readonly ConcurrentQueue<string> Timeline = new();
    static readonly ConcurrentQueue<(bool Redelivered, double At)> Deliveries = new();   // ship-order deliveries (PreReceive)
    static int _receivesCompleted, _receiveFaults, _shippedEvents;
    static readonly ConcurrentQueue<string> Warnings = new();

    static string Now() => $"{Clock.Elapsed.TotalSeconds:0.00}s";
    static void Note(string what) => Timeline.Enqueue($"{what}@{Now()}");

    public sealed class ShipOrderConsumer(InboxDb db) : IConsumer<ShipOrder>
    {
        public async Task Consume(ConsumeContext<ShipOrder> context)
        {
            Interlocked.Increment(ref _consumerCalls);
            Note($"consumer called (msg {Short(context.MessageId)})");
            db.Shipments.Add(new Shipment { OrderId = context.Message.OrderId, MessageId = context.MessageId!.Value });
            await context.Publish(new OrderShipped(context.Message.OrderId));
            await db.SaveChangesAsync(context.CancellationToken);
        }
    }

    public sealed class OrderShippedCounter : IConsumer<OrderShipped>
    {
        public Task Consume(ConsumeContext<OrderShipped> context) { Interlocked.Increment(ref _shippedEvents); return Task.CompletedTask; }
    }

    // On the ship-order endpoint, outside the outbox filter: when armed, holds the first delivery after the inbox
    // transaction has committed (next.Send has returned), so the test can close the connection before the ack.
    sealed class CutOffAfterCommit : IFilter<ConsumeContext>
    {
        public static int Armed;
        public static TaskCompletionSource Committed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public static TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task Send(ConsumeContext context, IPipe<ConsumeContext> next)
        {
            await next.Send(context);
            if (Interlocked.Exchange(ref Armed, 0) == 1)
            {
                Note("committed, holding before ack");
                Committed.TrySetResult();
                await Release.Task.WaitAsync(TimeSpan.FromSeconds(60));
                Note("released");
            }
        }
        public void Probe(ProbeContext context) { }
    }

    sealed class ReceiveCounter : IReceiveObserver
    {
        static bool IsShipOrder(ReceiveContext c) => c.InputAddress.AbsolutePath.EndsWith("/ship-order");
        public Task PreReceive(ReceiveContext context)
        {
            if (IsShipOrder(context)) { Deliveries.Enqueue((context.Redelivered, Clock.Elapsed.TotalSeconds)); Note($"delivery{(context.Redelivered ? " (redelivered)" : "")}"); }
            return Task.CompletedTask;
        }
        public Task PostReceive(ReceiveContext context)
        {
            if (IsShipOrder(context)) { Interlocked.Increment(ref _receivesCompleted); Note("receive+ack ok"); }
            return Task.CompletedTask;
        }
        public Task ReceiveFault(ReceiveContext context, Exception exception)
        {
            if (IsShipOrder(context)) { Interlocked.Increment(ref _receiveFaults); Note($"receive fault {exception.GetType().Name}"); }
            return Task.CompletedTask;
        }
        public Task PostConsume<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType) where T : class => Task.CompletedTask;
        public Task ConsumeFault<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType, Exception exception) where T : class => Task.CompletedTask;
    }

    sealed class WarningCollector : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new Logger();
        public void Dispose() { }
        sealed class Logger : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel < LogLevel.Warning) return;
                var m = formatter(state, exception).Split('\n')[0].Trim();
                Warnings.Enqueue($"{logLevel} {(m.Length > 90 ? m[..90] + "..." : m)}@{Now()}");
            }
        }
    }

    static string Short(Guid? id) => id?.ToString()[^8..] ?? "null";   // NewId values share their first digits

    public enum Case { SameMessageIdThreeTimes, BrokerRedeliveryAfterCommit, SameMessageIdAfterWindow, NewMessageIdSameOrder }

    static readonly TimeSpan ShortWindow = TimeSpan.FromSeconds(3);
    static readonly TimeSpan ShortQueryDelay = TimeSpan.FromSeconds(1);

    async Task<IHost> StartHostAsync(bool shortWindow)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders().AddProvider(new WarningCollector());
        // Without this, host.StartAsync can return before the ship-order queue is bound, and a publish may be dropped unrouted.
        builder.Services.AddOptions<MassTransitHostOptions>().Configure(o =>
        {
            o.WaitUntilStarted = true;
            o.StartTimeout = TimeSpan.FromSeconds(60);   // slow CI runners: fail the start instead of hanging
        });
        builder.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(_postgres.GetConnectionString()));
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ShipOrderConsumer>();
            x.AddConsumer<OrderShippedCounter>();
            x.AddEntityFrameworkOutbox<InboxDb>(o =>
            {
                o.UsePostgres();
                if (shortWindow)
                {
                    o.DuplicateDetectionWindow = ShortWindow;   // default 30 min
                    o.QueryDelay = ShortQueryDelay;             // default 10 s: the cleanup sweep interval
                }
            });
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()));
                cfg.ConnectReceiveObserver(new ReceiveCounter());
                cfg.ReceiveEndpoint("ship-order", e =>
                {
                    e.UseFilter(new CutOffAfterCommit());
                    e.UseEntityFrameworkOutbox<InboxDb>(context);
                    e.ConfigureConsumer<ShipOrderConsumer>(context);
                });
                cfg.ReceiveEndpoint("order-shipped", e => e.ConfigureConsumer<OrderShippedCounter>(context));
            });
        });
        var host = builder.Build();
        using (var scope = host.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<InboxDb>().Database.EnsureCreatedAsync();
        await host.StartAsync();
        return host;
    }

    static async Task WaitUntil(Func<Task<bool>> condition, TimeSpan timeout, string what)
    {
        var sw = Stopwatch.StartNew();
        while (!await condition())
        {
            if (sw.Elapsed > timeout)
                throw new TimeoutException($"Timed out after {timeout.TotalSeconds:0} s waiting for: {what}. Timeline: {string.Join("; ", Timeline)}. " +
                    $"Calls {_consumerCalls}, receives {_receivesCompleted}/{_receiveFaults}, shipped {_shippedEvents}. Warnings: {string.Join(" | ", Warnings.Take(5))}");
            await Task.Delay(100);
        }
    }

    static Task WaitUntil(Func<bool> condition, TimeSpan timeout, string what) => WaitUntil(() => Task.FromResult(condition()), timeout, what);

    async Task<T> InDb<T>(IHost host, Func<InboxDb, Task<T>> query)
    {
        using var scope = host.Services.CreateScope();
        return await query(scope.ServiceProvider.GetRequiredService<InboxDb>());
    }

    async Task<string> Ctl(params string[] args)
    {
        var r = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", .. args]);
        var text = string.Join("; ", r.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        return r.ExitCode == 0 ? text : $"exit {r.ExitCode}: {r.Stderr.Split('\n')[0]}";
    }

    // ship-order queue as (ready, unacked).
    async Task<(int Ready, int Unacked)> ShipOrderQueue()
    {
        var line = (await Ctl("list_queues", "name", "messages_ready", "messages_unacknowledged"))
            .Split("; ").Select(l => l.Split('\t')).Single(p => p[0] == "ship-order");
        return (int.Parse(line[1]), int.Parse(line[2]));
    }

    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData(Case.SameMessageIdThreeTimes)]
    [InlineData(Case.BrokerRedeliveryAfterCommit)]
    [InlineData(Case.SameMessageIdAfterWindow)]
    [InlineData(Case.NewMessageIdSameOrder)]
    public async Task A_duplicate_ShipOrder_reaches_the_inbox(Case scenario)
    {
        _consumerCalls = 0; _receivesCompleted = 0; _receiveFaults = 0; _shippedEvents = 0;
        Timeline.Clear(); Deliveries.Clear(); Warnings.Clear();
        CutOffAfterCommit.Armed = scenario == Case.BrokerRedeliveryAfterCommit ? 1 : 0;
        CutOffAfterCommit.Committed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CutOffAfterCommit.Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        var total = Stopwatch.StartNew();
        using var host = await StartHostAsync(shortWindow: scenario == Case.SameMessageIdAfterWindow);
        var bus = host.Services.GetRequiredService<IBus>();
        var orderId = Guid.NewGuid();
        var messageId = NewId.NextGuid();
        Clock = Stopwatch.StartNew();
        Warnings.Clear();

        Task Publish(Guid? id) => bus.Publish(new ShipOrder(orderId), ctx => { if (id is { } m) ctx.MessageId = m; });
        Task FirstHandled() => WaitUntil(() => Volatile.Read(ref _receivesCompleted) >= 1 && Volatile.Read(ref _shippedEvents) >= 1, Timeout, "first copy handled");

        Note("publish copy 1"); await Publish(messageId);
        int expectedDeliveries;
        string extra = "";
        List<InboxState> afterSecondCopy = [];

        switch (scenario)
        {
            case Case.SameMessageIdThreeTimes:
                await FirstHandled();
                Note("publish copy 2"); await Publish(messageId);
                Note("publish copy 3"); await Publish(messageId);
                expectedDeliveries = 3;
                await WaitUntil(() => Volatile.Read(ref _receivesCompleted) >= 3, Timeout, "three receives completed");
                break;

            case Case.BrokerRedeliveryAfterCommit:
                await WaitUntil(() => CutOffAfterCommit.Committed.Task.IsCompleted, Timeout, "first copy committed");
                var before = await Ctl("list_connections", "name");
                var close = await _rabbit.ExecAsync(["rabbitmqctl", "close_all_connections", "test: cut off after commit"]);
                Assert.Equal(0, close.ExitCode);
                Note("connections closed");
                await WaitUntil(async () => !(await Ctl("list_connections", "name")).Split("; ").Intersect(before.Split("; ")).Any(),
                    Timeout, "old connection gone");
                CutOffAfterCommit.Release.TrySetResult();
                expectedDeliveries = 2;
                await WaitUntil(() => Volatile.Read(ref _receivesCompleted) >= 1 && Deliveries.Count >= 2, Timeout, "redelivered copy acked");
                break;

            case Case.SameMessageIdAfterWindow:
                await FirstHandled();
                var delivered = await InDb(host, db => db.Set<InboxState>().Where(s => s.MessageId == messageId).Select(s => s.Delivered).SingleAsync());
                Assert.NotNull(delivered);
                await WaitUntil(() => InDb(host, async db => !await db.Set<InboxState>().AnyAsync(s => s.MessageId == messageId)),
                    Timeout, "InboxState row removed by the cleanup service");
                var removedAfter = DateTime.UtcNow - delivered!.Value;
                Note("InboxState row gone");
                extra = $"InboxState row gone {removedAfter.TotalSeconds:0.0} s after its Delivered time (window {ShortWindow.TotalSeconds:0} s, QueryDelay {ShortQueryDelay.TotalSeconds:0} s, polled every 0.1 s)";
                Assert.True(removedAfter >= ShortWindow, "row must not be removed before the window");
                Note("publish copy 2 (same MessageId)"); await Publish(messageId);
                expectedDeliveries = 2;
                await WaitUntil(() => Volatile.Read(ref _receivesCompleted) >= 2 && Volatile.Read(ref _shippedEvents) >= 2, Timeout, "second copy handled");
                // Read now: with a 3 s window the cleanup can delete this row before the final read.
                afterSecondCopy = await InDb(host, db => db.Set<InboxState>().AsNoTracking().Where(s => s.MessageId == messageId).ToListAsync());
                extra += $"; InboxState right after copy 2: {afterSecondCopy.Count} row(s)" +
                    string.Concat(afterSecondCopy.Select(s => $" [ReceiveCount={s.ReceiveCount} Consumed={(s.Consumed is null ? "null" : "set")} Delivered={(s.Delivered is null ? "null" : "set")}]"));
                break;

            case Case.NewMessageIdSameOrder:
                await FirstHandled();
                Note("publish copy 2 (new MessageId)"); await Publish(null);
                expectedDeliveries = 2;
                await WaitUntil(() => Volatile.Read(ref _receivesCompleted) >= 2 && Volatile.Read(ref _shippedEvents) >= 2, Timeout, "second copy handled");
                break;

            default: throw new ArgumentOutOfRangeException(nameof(scenario));
        }

        // Settle: let any late duplicate event or redelivery show up, then read the queue and the tables.
        await Task.Delay(TimeSpan.FromSeconds(2));
        await WaitUntil(async () => await ShipOrderQueue() == (0, 0), Timeout, "ship-order queue empty");
        var settledAt = Now();

        var shipments = await InDb(host, db => db.Shipments.AsNoTracking().Where(s => s.OrderId == orderId).ToListAsync());
        var inbox = await InDb(host, db => db.Set<InboxState>().AsNoTracking().OrderBy(s => s.Id).ToListAsync());
        var outboxMessages = await InDb(host, db => db.Set<OutboxMessage>().CountAsync());
        var outboxStates = await InDb(host, db => db.Set<OutboxState>().CountAsync());
        var queue = await ShipOrderQueue();
        await host.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
        var deliveries = Deliveries.ToArray();

        output.WriteLine($"{scenario}:");
        output.WriteLine($"  deliveries to ship-order: {deliveries.Length} ({deliveries.Count(d => d.Redelivered)} flagged redelivered)");
        output.WriteLine($"  consumer calls (emails):  {_consumerCalls}");
        output.WriteLine($"  Shipment rows:            {shipments.Count} (distinct MessageIds {shipments.Select(s => s.MessageId).Distinct().Count()})");
        output.WriteLine($"  OrderShipped received:    {_shippedEvents}");
        output.WriteLine($"  receives ok / faulted:    {_receivesCompleted} / {_receiveFaults}");
        output.WriteLine($"  InboxState rows:          {inbox.Count}{string.Concat(inbox.Select(s => $" [msg {Short(s.MessageId)} ReceiveCount={s.ReceiveCount} Consumed={(s.Consumed is null ? "null" : "set")} Delivered={(s.Delivered is null ? "null" : "set")}]"))}");
        output.WriteLine($"  OutboxMessage rows:       {outboxMessages}, OutboxState rows: {outboxStates}");
        output.WriteLine($"  ship-order queue:         ready {queue.Ready}, unacked {queue.Unacked} (settled at {settledAt})");
        if (extra != "") output.WriteLine($"  {extra}");
        output.WriteLine($"  timeline:                 {string.Join("; ", Timeline)}");
        output.WriteLine($"  warnings/errors:          {Warnings.Count}{(Warnings.IsEmpty ? "" : " first: " + string.Join(" | ", Warnings.Take(3)))}");
        output.WriteLine($"  case run time:            {total.Elapsed.TotalSeconds:0.0} s (including host start, excluding containers)");

        Assert.Equal(expectedDeliveries, deliveries.Length);
        Assert.Equal((0, 0), queue);
        Assert.Equal(0, outboxMessages);              // the consumer outbox removes its rows once delivered
        Assert.Equal(_consumerCalls, shipments.Count); // the row and the call go together: one transaction per call
        Assert.Equal(_consumerCalls, _shippedEvents);  // and one OrderShipped per committed call
        switch (scenario)
        {
            case Case.SameMessageIdThreeTimes:
                Assert.Equal(1, _consumerCalls);
                Assert.Single(inbox);
                break;
            case Case.BrokerRedeliveryAfterCommit:
                Assert.Equal(1, _consumerCalls);
                Assert.True(deliveries[1].Redelivered);
                Assert.Equal(1, _receiveFaults);       // the first ack failed on the closed channel
                Assert.Single(inbox);
                break;
            case Case.SameMessageIdAfterWindow:
                Assert.Equal(2, _consumerCalls);
                Assert.Single(shipments.Select(s => s.MessageId).Distinct());  // the same MessageId, processed twice
                Assert.Single(afterSecondCopy);        // a fresh row for the second copy, read before the cleanup can remove it
                Assert.True(inbox.Count <= 1);         // by the final read the cleanup may already have removed it
                break;
            case Case.NewMessageIdSameOrder:
                Assert.Equal(2, _consumerCalls);
                Assert.Equal(2, shipments.Select(s => s.MessageId).Distinct().Count());
                Assert.Equal(2, inbox.Count);
                break;
        }
    }
}
