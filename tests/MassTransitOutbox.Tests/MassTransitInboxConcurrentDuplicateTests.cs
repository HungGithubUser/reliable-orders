using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// MassTransit 8.5.13's Entity Framework Core inbox when copies of ONE MessageId are in flight at the same moment, on a real
// RabbitMQ 4.1 and PostgreSQL 17. The follow-up to MassTransitInboxDuplicateWindowTests, where every duplicate arrived after
// the first copy had finished. Same consumer shape: ShipOrder -> one Shipment row through the same DbContext, one OrderShipped
// through the outbox, one static counter outside the transaction (the "email"). The consumer is slow (2 s) so the copies overlap.
// A filter in front of the outbox records each copy's attempts, and in the "AtOnce" cases holds every copy until all of them
// have arrived (a barrier), so they enter the inbox together. A background poll of pg_stat_activity records sessions that
// wait on a lock. Cases:
//  - TwoCopiesAtOnceOneEndpoint: two copies, one endpoint, PrefetchCount and ConcurrentMessageLimit 8;
//  - SecondCopyWhileConsumerRuns: the second copy is published once the consumer has started on the first;
//  - TwoCopiesAtOnceTwoInstances: two buses (two hosts) on the same queue, each PrefetchCount 1 and ConcurrentMessageLimit 1;
//  - ThreeCopiesAtOnceOneEndpoint: three copies, one endpoint;
//  - TwoCopiesAtOnceWithRetry: as the first case, with UseMessageRetry(Interval(5, 500 ms)) on the endpoint.
public sealed class MassTransitInboxConcurrentDuplicateTests(ITestOutputHelper output) : IAsyncLifetime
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
        public int Copy { get; set; }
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
    static readonly TimeSpan ConsumerWork = TimeSpan.FromSeconds(2);
    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    static int _consumerCalls, _shippedEvents, _deliveries, _attemptsInFlight;
    static int _copies;                                                     // copies expected in flight for this case
    static int _barrier;                                                    // 1: hold each copy until all have arrived
    static int _entered;
    static TaskCompletionSource AllEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    static TaskCompletionSource ConsumerStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    static readonly ConcurrentQueue<string> Timeline = new();
    static readonly ConcurrentQueue<Attempt> Attempts = new();
    static readonly ConcurrentQueue<(double Start, double End, int Copy)> ConsumerRuns = new();
    static readonly ConcurrentQueue<string> Warnings = new();
    static readonly ConcurrentDictionary<string, byte> ExceptionChains = new();

    sealed record Attempt(int Copy, string Instance, int Retry, double Entered, double Released, double Left, string Outcome, string? SqlState);

    static double T() => Clock.Elapsed.TotalSeconds;
    static string Now() => $"{T():0.00}s";
    static void Note(string what) => Timeline.Enqueue($"{what}@{Now()}");
    static int CopyOf(ConsumeContext c) => c.Headers.Get<int>("copy") ?? 0;

    public sealed class ShipOrderConsumer(InboxDb db) : IConsumer<ShipOrder>
    {
        public async Task Consume(ConsumeContext<ShipOrder> context)
        {
            var copy = CopyOf(context);
            var start = T();
            Interlocked.Increment(ref _consumerCalls);
            Note($"consumer started (copy {copy})");
            ConsumerStarted.TrySetResult();
            // Keep the first copy inside the consumer (and its row lock) until every copy has reached the endpoint, then work 2 s.
            await AllEntered.Task.WaitAsync(Timeout);
            await Task.Delay(ConsumerWork);
            db.Shipments.Add(new Shipment { OrderId = context.Message.OrderId, MessageId = context.MessageId!.Value, Copy = copy });
            await context.Publish(new OrderShipped(context.Message.OrderId));
            await db.SaveChangesAsync(context.CancellationToken);
            ConsumerRuns.Enqueue((start, T(), copy));
            Note($"consumer done (copy {copy})");
        }
    }

    public sealed class OrderShippedCounter : IConsumer<OrderShipped>
    {
        public Task Consume(ConsumeContext<OrderShipped> context) { Interlocked.Increment(ref _shippedEvents); return Task.CompletedTask; }
    }

    // On the ship-order endpoint, in front of the outbox filter (and inside the retry filter, when there is one):
    // records every attempt of every copy, and in the barrier cases holds each copy until all copies have arrived.
    sealed class CopyTracker(string instance) : IFilter<ConsumeContext>
    {
        public async Task Send(ConsumeContext context, IPipe<ConsumeContext> next)
        {
            var copy = CopyOf(context);
            var retry = context.GetRetryAttempt();
            var entered = T();
            var callsBefore = Volatile.Read(ref _consumerCalls);
            Note($"copy {copy} entered on {instance} (retry {retry})");
            if (Interlocked.Increment(ref _entered) >= _copies) AllEntered.TrySetResult();
            if (Volatile.Read(ref _barrier) == 1)
                await AllEntered.Task.WaitAsync(Timeout);
            var released = T();
            Interlocked.Increment(ref _attemptsInFlight);
            try
            {
                await next.Send(context);
                var outcome = Volatile.Read(ref _consumerCalls) > callsBefore && ConsumerRuns.Any(r => r.Copy == copy) ? "consumed" : "skipped";
                Attempts.Enqueue(new Attempt(copy, instance, retry, entered, released, T(), outcome, null));
                Note($"copy {copy} {outcome} (retry {retry})");
            }
            catch (Exception ex)
            {
                var pg = Flatten(ex).OfType<PostgresException>().FirstOrDefault();
                var outer = ex.GetType().Name;
                var first = ex.Message.Split('\n')[0].Trim();
                ExceptionChains.TryAdd(string.Join(" -> ", Flatten(ex).Select(e => e.GetType().Name)) +
                    $" [{pg?.SqlState}: {pg?.MessageText}] outer message: {(first.Length > 120 ? first[..120] + "..." : first)}", 0);
                Attempts.Enqueue(new Attempt(copy, instance, retry, entered, released, T(), $"fault {outer}", pg?.SqlState));
                Note($"copy {copy} fault {outer} {pg?.SqlState} (retry {retry})");
                throw;
            }
            finally { Interlocked.Decrement(ref _attemptsInFlight); }
        }
        public void Probe(ProbeContext context) { }
    }

    static IEnumerable<Exception> Flatten(Exception e)
    {
        for (var x = e; x != null; x = x.InnerException) yield return x;
    }

    sealed class ReceiveCounter : IReceiveObserver
    {
        static bool IsShipOrder(ReceiveContext c) => c.InputAddress.AbsolutePath.EndsWith("/ship-order");
        public Task PreReceive(ReceiveContext context) { if (IsShipOrder(context)) Interlocked.Increment(ref _deliveries); return Task.CompletedTask; }
        public Task PostReceive(ReceiveContext context) => Task.CompletedTask;
        public Task ReceiveFault(ReceiveContext context, Exception exception) => Task.CompletedTask;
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
                Warnings.Enqueue($"{logLevel} {(m.Length > 110 ? m[..110] + "..." : m)}@{Now()}");
            }
        }
    }

    public enum Case { TwoCopiesAtOnceOneEndpoint, SecondCopyWhileConsumerRuns, TwoCopiesAtOnceTwoInstances, ThreeCopiesAtOnceOneEndpoint, TwoCopiesAtOnceWithRetry }

    async Task<IHost> StartHostAsync(string instance, int concurrency, bool retry)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders().AddProvider(new WarningCollector());
        builder.Services.AddOptions<MassTransitHostOptions>().Configure(o =>
        {
            o.WaitUntilStarted = true;                   // or a publish right after StartAsync can go unrouted
            o.StartTimeout = TimeSpan.FromSeconds(60);   // slow CI runners: fail the start instead of hanging
        });
        builder.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(_postgres.GetConnectionString()));
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ShipOrderConsumer>();
            x.AddConsumer<OrderShippedCounter>();
            x.AddEntityFrameworkOutbox<InboxDb>(o => o.UsePostgres());
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()));
                cfg.ConnectReceiveObserver(new ReceiveCounter());
                cfg.ReceiveEndpoint("ship-order", e =>
                {
                    e.PrefetchCount = concurrency;
                    e.ConcurrentMessageLimit = concurrency;
                    if (retry) e.UseMessageRetry(r => r.Interval(5, TimeSpan.FromMilliseconds(500)));
                    e.UseFilter(new CopyTracker(instance));
                    e.UseEntityFrameworkOutbox<InboxDb>(context);
                    e.ConfigureConsumer<ShipOrderConsumer>(context);
                });
                cfg.ReceiveEndpoint("order-shipped", e => e.ConfigureConsumer<OrderShippedCounter>(context));
            });
        });
        var host = builder.Build();
        using (var scope = host.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<InboxDb>().Database.EnsureCreatedAsync();
        await host.StartAsync(new CancellationTokenSource(TimeSpan.FromSeconds(90)).Token);
        return host;
    }

    static async Task WaitUntil(Func<Task<bool>> condition, TimeSpan timeout, string what)
    {
        var sw = Stopwatch.StartNew();
        while (!await condition())
        {
            if (sw.Elapsed > timeout)
                throw new TimeoutException($"Timed out after {timeout.TotalSeconds:0} s waiting for: {what}. Timeline: {string.Join("; ", Timeline)}. " +
                    $"Calls {_consumerCalls}, deliveries {_deliveries}, shipped {_shippedEvents}. Warnings: {string.Join(" | ", Warnings.Take(5))}");
            await Task.Delay(100);
        }
    }

    static Task WaitUntil(Func<bool> condition, TimeSpan timeout, string what) => WaitUntil(() => Task.FromResult(condition()), timeout, what);

    static async Task<T> InDb<T>(IHost host, Func<InboxDb, Task<T>> query)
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

    // (ready, unacked) for a queue; (0, 0) if it does not exist (ship-order_error is created on the first fault).
    async Task<(int Ready, int Unacked)> Queue(string name)
    {
        var line = (await Ctl("list_queues", "name", "messages_ready", "messages_unacknowledged"))
            .Split("; ").Select(l => l.Split('\t')).SingleOrDefault(p => p[0] == name);
        return line is null ? (0, 0) : (int.Parse(line[1]), int.Parse(line[2]));
    }

    // Polls pg_stat_activity every 50 ms for sessions of this database that wait on a lock. Records the most at once.
    sealed class LockWaitPoll(string connectionString) : IAsyncDisposable
    {
        readonly CancellationTokenSource _stop = new();
        Task? _loop;
        public int MaxWaiting;
        public readonly ConcurrentDictionary<string, int> Seen = new();   // "wait_event: query start" -> polls seen

        public void Start() => _loop = Task.Run(async () =>
        {
            await using var conn = new NpgsqlConnection(connectionString);
            await conn.OpenAsync();
            while (!_stop.IsCancellationRequested)
            {
                await using var cmd = new NpgsqlCommand(
                    "SELECT wait_event, left(regexp_replace(query, '\\s+', ' ', 'g'), 48) FROM pg_stat_activity " +
                    "WHERE wait_event_type = 'Lock' AND datname = current_database() AND pid <> pg_backend_pid()", conn);
                var n = 0;
                await using (var r = await cmd.ExecuteReaderAsync())
                    while (await r.ReadAsync()) { n++; Seen.AddOrUpdate($"{r.GetString(0)}: {r.GetString(1)}", 1, (_, v) => v + 1); }
                if (n > MaxWaiting) MaxWaiting = n;
                try { await Task.Delay(50, _stop.Token); } catch (OperationCanceledException) { }
            }
        });

        public async ValueTask DisposeAsync()
        {
            _stop.Cancel();
            if (_loop != null) await _loop.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Theory]
    [InlineData(Case.TwoCopiesAtOnceOneEndpoint)]
    [InlineData(Case.SecondCopyWhileConsumerRuns)]
    [InlineData(Case.TwoCopiesAtOnceTwoInstances)]
    [InlineData(Case.ThreeCopiesAtOnceOneEndpoint)]
    [InlineData(Case.TwoCopiesAtOnceWithRetry)]
    public async Task Concurrent_copies_of_one_MessageId_reach_the_inbox(Case scenario)
    {
        var copies = scenario == Case.ThreeCopiesAtOnceOneEndpoint ? 3 : 2;
        _consumerCalls = 0; _shippedEvents = 0; _deliveries = 0; _attemptsInFlight = 0; _entered = 0;
        _copies = copies;
        _barrier = scenario == Case.SecondCopyWhileConsumerRuns ? 0 : 1;
        AllEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        ConsumerStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Timeline.Clear(); Attempts.Clear(); ConsumerRuns.Clear(); Warnings.Clear(); ExceptionChains.Clear();

        var total = Stopwatch.StartNew();
        var twoInstances = scenario == Case.TwoCopiesAtOnceTwoInstances;
        var retry = scenario == Case.TwoCopiesAtOnceWithRetry;
        List<IHost> hosts = [await StartHostAsync("A", twoInstances ? 1 : 8, retry)];
        if (twoInstances) hosts.Add(await StartHostAsync("B", 1, retry));
        var bus = hosts[0].Services.GetRequiredService<IBus>();
        var orderId = Guid.NewGuid();
        var messageId = NewId.NextGuid();

        await using var poll = new LockWaitPoll(_postgres.GetConnectionString());
        poll.Start();
        Clock = Stopwatch.StartNew();
        Warnings.Clear();

        Task Publish(int copy) => bus.Publish(new ShipOrder(orderId), ctx => { ctx.MessageId = messageId; ctx.Headers.Set("copy", copy); });

        if (scenario == Case.SecondCopyWhileConsumerRuns)
        {
            Note("publish copy 1"); await Publish(1);
            await ConsumerStarted.Task.WaitAsync(Timeout);
            Note("publish copy 2"); await Publish(2);
        }
        else
        {
            for (var c = 1; c <= copies; c++) { Note($"publish copy {c}"); await Publish(c); }
        }

        await AllEntered.Task.WaitAsync(Timeout);
        await WaitUntil(() => Volatile.Read(ref _consumerCalls) >= 1 && Volatile.Read(ref _shippedEvents) >= 1, Timeout, "one copy consumed and its event received");
        // Settle: every copy acked or moved to _error, nothing in flight, then 2 s for anything late.
        await WaitUntil(async () => await Queue("ship-order") == (0, 0) && Volatile.Read(ref _attemptsInFlight) == 0, Timeout, "ship-order queue empty");
        await Task.Delay(TimeSpan.FromSeconds(2));
        await WaitUntil(async () => await Queue("ship-order") == (0, 0), Timeout, "ship-order queue still empty");
        var settledAt = Now();
        await poll.DisposeAsync();

        var shipments = await InDb(hosts[0], db => db.Shipments.AsNoTracking().Where(s => s.OrderId == orderId).ToListAsync());
        var inbox = await InDb(hosts[0], db => db.Set<InboxState>().AsNoTracking().ToListAsync());
        var outboxMessages = await InDb(hosts[0], db => db.Set<OutboxMessage>().CountAsync());
        var errorQueue = await Queue("ship-order_error");
        var mainQueue = await Queue("ship-order");
        foreach (var h in hosts) await h.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
        foreach (var h in hosts) h.Dispose();

        var attempts = Attempts.OrderBy(a => a.Entered).ToArray();
        var finals = attempts.GroupBy(a => a.Copy).Select(g => g.OrderBy(a => a.Retry).Last()).ToArray();   // each copy's last attempt
        var consumed = finals.Count(a => a.Outcome == "consumed");
        var skipped = finals.Count(a => a.Outcome == "skipped");
        var faulted = finals.Count(a => a.Outcome.StartsWith("fault"));
        var run = ConsumerRuns.Single();

        output.WriteLine($"{scenario}:");
        output.WriteLine($"  copies published:         {copies} (same MessageId {messageId.ToString()[^8..]})");
        output.WriteLine($"  deliveries to ship-order: {_deliveries}");
        output.WriteLine($"  attempts (all retries):   {attempts.Length}");
        foreach (var a in attempts)
            output.WriteLine($"  attempt copy {a.Copy} on {a.Instance} retry {a.Retry}: entered {a.Entered:0.00}s, into inbox {a.Released:0.00}s, " +
                             $"left {a.Left:0.00}s ({a.Left - a.Released:0.00} s in inbox+consumer): {a.Outcome}{(a.SqlState is null ? "" : " SqlState " + a.SqlState)}");
        output.WriteLine($"  consumer run:             copy {run.Copy}, {run.Start:0.00}s to {run.End:0.00}s");
        output.WriteLine($"  final outcome per copy:   consumed {consumed}, skipped {skipped}, faulted {faulted}");
        output.WriteLine($"  consumer calls (emails):  {_consumerCalls}");
        output.WriteLine($"  Shipment rows:            {shipments.Count}");
        output.WriteLine($"  OrderShipped received:    {_shippedEvents}");
        output.WriteLine($"  ship-order_error queue:   {errorQueue.Ready} ready");
        output.WriteLine($"  ship-order queue:         ready {mainQueue.Ready}, unacked {mainQueue.Unacked} (settled at {settledAt})");
        output.WriteLine($"  InboxState rows:          {inbox.Count}{string.Concat(inbox.Select(s => $" [ReceiveCount={s.ReceiveCount} Consumed={(s.Consumed is null ? "null" : "set")} Delivered={(s.Delivered is null ? "null" : "set")}]"))}");
        output.WriteLine($"  OutboxMessage rows:       {outboxMessages}");
        output.WriteLine($"  lock waits seen:          max {poll.MaxWaiting} session(s) at once; {(poll.Seen.IsEmpty ? "none" : string.Join(" | ", poll.Seen.Select(kv => $"{kv.Key} ({kv.Value} polls)")))}");
        foreach (var chain in ExceptionChains.Keys)
            output.WriteLine($"  exception:                {chain}");
        output.WriteLine($"  timeline:                {string.Join("; ", Timeline)}");
        output.WriteLine($"  warnings/errors:          {Warnings.Count}{(Warnings.IsEmpty ? "" : " first: " + string.Join(" | ", Warnings.Take(4)))}");
        output.WriteLine($"  case run time:            {total.Elapsed.TotalSeconds:0.0} s (including host start, excluding containers)");

        // Invariants. The inbox lets exactly one copy run the consumer; every other copy is acked without it or faults.
        Assert.Equal(copies, finals.Length);
        Assert.Equal(1, _consumerCalls);
        Assert.Single(shipments);
        Assert.Equal(1, _shippedEvents);
        Assert.Equal(1, consumed);
        Assert.Equal(copies - 1, skipped + faulted);
        Assert.Equal(faulted, errorQueue.Ready);       // a copy that faults on its last attempt is moved to _error
        Assert.Equal((0, 0), mainQueue);
        Assert.Equal(0, outboxMessages);
        Assert.Single(inbox);
        Assert.Equal(copies, _deliveries);
        // Overlap: every copy entered the endpoint before the consumer finished (the consumer waits for all of them).
        Assert.All(attempts.GroupBy(a => a.Copy), g => Assert.True(g.Min(a => a.Entered) < run.End));
        if (retry)
        {
            Assert.Contains(attempts, a => a.Outcome.StartsWith("fault")); // the losing copy did fail first
            Assert.Equal(0, faulted);                                      // retry turned its error into a skip
        }
    }
}
