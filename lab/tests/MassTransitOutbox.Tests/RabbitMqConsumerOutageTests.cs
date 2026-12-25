using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// What happens, with MassTransit 8.5 on a real RabbitMQ 4.1, when the broker goes away while a consumer is in the middle
// of handling a message? Two messages are published; the consumer records that it started, works (Task.Delay that ignores
// the token, like code that does not check it), records a side effect and returns. While both handlers are working:
//  - the RabbitMQ application is stopped and started 10 s later (8 s of work, or until it has stopped if that is later);
//  - the broker is frozen with docker pause for 20 s, default heartbeat (8 s of work, or until the freeze has begun if that is later: the ack is written during the freeze);
//  - the broker is frozen for 40 s with h.Heartbeat(5) (30 s of work: the client should give up on the connection,
//    after about three missed 5 s heartbeats, before the handler finishes and acks).
// No retry, redelivery or outbox is configured: MassTransit defaults. A second side-effect store, keyed by MessageId,
// shows what an idempotent side effect records in the same run. rabbitmqctl shows the queue and the connections.
public sealed class RabbitMqConsumerOutageTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();

    public Task InitializeAsync() => _rabbit.StartAsync();
    public Task DisposeAsync() => _rabbit.DisposeAsync().AsTask();

    public record Work(string Name);

    static TimeSpan WorkTime = TimeSpan.FromSeconds(8);
    static TaskCompletionSource BrokerGone = new();  // set once the outage has begun
    static Stopwatch Clock = Stopwatch.StartNew();
    static readonly ConcurrentQueue<string> Timeline = new();
    static readonly ConcurrentQueue<(string Name, bool Redelivered)> Starts = new();
    static readonly ConcurrentQueue<string> SideEffects = new();                       // plain side effect: one row per run
    static readonly ConcurrentDictionary<Guid, string> IdempotentSideEffects = new();  // keyed by MessageId: one row per message
    static readonly ConcurrentQueue<string> ConsumeOutcomes = new();
    static readonly ConcurrentQueue<string> ReceiveOutcomes = new();
    static readonly ConcurrentQueue<string> Warnings = new();
    static readonly ConcurrentQueue<string> ConnectionLog = new();
    static long _lastActivityTicks;

    static string Now() => $"{Clock.Elapsed.TotalSeconds:0.0}s";
    static void Note(string what) { Timeline.Enqueue($"{what}@{Now()}"); Interlocked.Exchange(ref _lastActivityTicks, Clock.ElapsedTicks); }

    public sealed class SlowConsumer : IConsumer<Work>
    {
        public async Task Consume(ConsumeContext<Work> context)
        {
            var redelivered = context.ReceiveContext.Redelivered;
            Starts.Enqueue((context.Message.Name, redelivered));
            Note($"{context.Message.Name} started{(redelivered ? " (redelivered)" : "")}");
            await Task.Delay(WorkTime);  // the work; deliberately does not observe context.CancellationToken
            // On a busy machine the outage can begin later than that, and the ack must not come before it. The limit only keeps a failed test from hanging.
            await Task.WhenAny(BrokerGone.Task, Task.Delay(TimeSpan.FromMinutes(1)));
            SideEffects.Enqueue(context.Message.Name);
            IdempotentSideEffects.TryAdd(context.MessageId!.Value, context.Message.Name);
            Note($"{context.Message.Name} side effect{(context.CancellationToken.IsCancellationRequested ? " (token cancelled)" : "")}");
        }
    }

    // ConsumeObserver: did Consume return or throw? ReceiveObserver: did the whole receive, including the ack, succeed?
    sealed class Observer : IConsumeObserver, IReceiveObserver
    {
        public Task PreConsume<T>(ConsumeContext<T> context) where T : class => Task.CompletedTask;
        public Task PostConsume<T>(ConsumeContext<T> context) where T : class
        { ConsumeOutcomes.Enqueue($"{Name(context)} consume completed@{Now()}"); return Task.CompletedTask; }
        public Task ConsumeFault<T>(ConsumeContext<T> context, Exception exception) where T : class
        { ConsumeOutcomes.Enqueue($"{Name(context)} consume faulted {exception.GetType().Name}@{Now()}"); return Task.CompletedTask; }

        public Task PreReceive(ReceiveContext context) => Task.CompletedTask;
        public Task PostReceive(ReceiveContext context)
        { ReceiveOutcomes.Enqueue($"receive+ack ok@{Now()}"); Note("ack ok"); return Task.CompletedTask; }
        public Task PostConsume<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType) where T : class => Task.CompletedTask;
        public Task ConsumeFault<T>(ConsumeContext<T> context, TimeSpan duration, string consumerType, Exception exception) where T : class => Task.CompletedTask;
        public Task ReceiveFault(ReceiveContext context, Exception exception)
        {
            var inner = exception.InnerException is { } i ? $" <- {i.GetType().Name}" : "";
            ReceiveOutcomes.Enqueue($"receive fault {exception.GetType().Name}{inner}: {Short(exception.Message)}@{Now()}");
            Note("receive fault");
            return Task.CompletedTask;
        }
        static string Name<T>(ConsumeContext<T> c) where T : class => c.Message is Work w ? w.Name : typeof(T).Name;
    }

    // Warnings and errors from anywhere, plus MassTransit debug lines about connections, channels and shutdowns.
    sealed class LogCollector : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new Logger(categoryName);
        public void Dispose() { }
        sealed class Logger(string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                var message = formatter(state, exception);
                var line = $"{logLevel} {Short(message)}{(exception is null ? "" : $" ({exception.GetType().Name})")}@{Now()}";
                if (logLevel >= LogLevel.Warning) Warnings.Enqueue(line);
                if (category.StartsWith("MassTransit") &&
                    (message.Contains("Shutdown") || message.Contains("Connect") || message.Contains("Faulted")))
                    ConnectionLog.Enqueue(line);
            }
        }
    }

    static string Short(string s) { s = s.Split('\n')[0].Trim(); return s.Length > 110 ? s[..110] + "..." : s; }

    async Task<string> Ctl(params string[] args)
    {
        var r = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", .. args]);
        var text = string.Join("; ", r.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        return r.ExitCode == 0 ? text : $"exit {r.ExitCode}: {Short(r.Stderr)}";
    }

    Task<string> Queues() => Ctl("list_queues", "name", "durable", "messages_ready", "messages_unacknowledged");
    Task<string> Connections() => Ctl("list_connections", "name", "timeout", "connected_at");

    // The consumer's queue line ("Slow\ttrue\t0\t0") as (ready, unacked).
    static (int Ready, int Unacked) SlowQueue(string queues)
    {
        var parts = queues.Split("; ").Select(l => l.Split('\t')).Single(p => p[0] == "Slow");
        return (int.Parse(parts[2]), int.Parse(parts[3]));
    }

    public enum Outage { BrokerAppStoppedFor10s, BrokerFrozenFor20s, BrokerFrozenFor40sWith5sHeartbeat }

    [Theory]
    [InlineData(Outage.BrokerAppStoppedFor10s)]
    [InlineData(Outage.BrokerFrozenFor20s)]
    [InlineData(Outage.BrokerFrozenFor40sWith5sHeartbeat)]
    public async Task Broker_goes_away_while_the_consumer_is_working(Outage outage)
    {
        Timeline.Clear(); Starts.Clear(); SideEffects.Clear(); IdempotentSideEffects.Clear();
        ConsumeOutcomes.Clear(); ReceiveOutcomes.Clear(); Warnings.Clear(); ConnectionLog.Clear();
        BrokerGone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        WorkTime = TimeSpan.FromSeconds(outage == Outage.BrokerFrozenFor40sWith5sHeartbeat ? 30 : 8);

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(new LogCollector()));
        services.AddMassTransit(x =>
        {
            x.AddConsumer<SlowConsumer>();
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()), h =>
                {
                    if (outage == Outage.BrokerFrozenFor40sWith5sHeartbeat) h.Heartbeat(5);
                });
                var observer = new Observer();
                cfg.ConnectConsumeObserver(observer);
                cfg.ConnectReceiveObserver(observer);
                cfg.ConfigureEndpoints(context);  // no UseMessageRetry, no redelivery, no outbox
            });
        });
        await using var provider = services.BuildServiceProvider();
        var busControl = provider.GetRequiredService<IBusControl>();
        await busControl.StartAsync();
        var bus = provider.GetRequiredService<IBus>();

        Clock = Stopwatch.StartNew();
        ConnectionLog.Clear(); Warnings.Clear();  // drop bus start-up lines, stamped with the previous clock
        await bus.Publish(new Work("A"));
        await bus.Publish(new Work("B"));
        for (var i = 0; i < 100 && Starts.Count < 2; i++) await Task.Delay(100);
        Assert.Equal(2, Starts.Count);  // both handlers are now working
        var connectionsBefore = await Connections();
        var queuesDuringWork = await Queues();

        if (outage == Outage.BrokerAppStoppedFor10s)
        {
            var r = await _rabbit.ExecAsync(["rabbitmqctl", "stop_app"]);
            Assert.Equal(0, r.ExitCode);
            Note("broker app stopped");
            BrokerGone.SetResult();
            await Task.Delay(TimeSpan.FromSeconds(10));
            var s = await _rabbit.ExecAsync(["rabbitmqctl", "start_app"]);
            Note($"broker app started (exit {s.ExitCode})");
        }
        else
        {
            await _rabbit.PauseAsync();
            Note("broker frozen");
            BrokerGone.SetResult();
            await Task.Delay(TimeSpan.FromSeconds(outage == Outage.BrokerFrozenFor20s ? 20 : 40));
            await _rabbit.UnpauseAsync();
            Note("broker unfrozen");
        }

        // Settle: every handler that started has returned, and nothing new has happened for 20 s (at most 150 s).
        var settle = Stopwatch.StartNew();
        while (settle.Elapsed < TimeSpan.FromSeconds(150))
        {
            var quiet = TimeSpan.FromTicks((long)((Clock.ElapsedTicks - Interlocked.Read(ref _lastActivityTicks)) * (TimeSpan.TicksPerSecond / (double)Stopwatch.Frequency)));
            if (SideEffects.Count >= Starts.Count && quiet > TimeSpan.FromSeconds(20)) break;
            await Task.Delay(250);
        }
        var lastSideEffect = Timeline.Where(e => e.Contains("side effect")).LastOrDefault() ?? "none";
        var queuesAfterSettle = await Queues();
        var connectionsAfter = await Connections();

        await busControl.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
        var queuesAfterStop = await Queues();

        var starts = Starts.ToArray();
        output.WriteLine($"{outage} (work {WorkTime.TotalSeconds:0} s):");
        output.WriteLine($"  handler starts:        {starts.Length} [{string.Join(", ", starts.Select(s => s.Name + (s.Redelivered ? " redelivered" : "")))}]");
        output.WriteLine($"  side effects (plain):  {SideEffects.Count} [{string.Join(", ", SideEffects)}]");
        output.WriteLine($"  side effects (by id):  {IdempotentSideEffects.Count}");
        output.WriteLine($"  consume outcomes:      {string.Join("; ", ConsumeOutcomes)}");
        output.WriteLine($"  receive (ack) results: {string.Join("; ", ReceiveOutcomes)}");
        output.WriteLine($"  last side effect:      {lastSideEffect}");
        output.WriteLine($"  timeline:              {string.Join("; ", Timeline)}");
        output.WriteLine($"  queues during work:    {queuesDuringWork}");
        output.WriteLine($"  queues after settle:   {queuesAfterSettle}");
        output.WriteLine($"  queues after stop:     {queuesAfterStop}");
        output.WriteLine($"  connections before:    {connectionsBefore.Replace(" -> ", " to ")}");
        output.WriteLine($"  connections after:     {connectionsAfter.Replace(" -> ", " to ")}");
        output.WriteLine($"  connection log:        {ConnectionLog.Count}{(ConnectionLog.IsEmpty ? "" : " " + string.Join(" | ", ConnectionLog.Take(8)))}");
        output.WriteLine($"  warnings/errors:       {Warnings.Count}{(Warnings.IsEmpty ? "" : " first: " + string.Join(" | ", Warnings.Take(4)))}");

        Assert.Equal(2, IdempotentSideEffects.Count);                 // every message was handled at least once
        Assert.DoesNotContain(ConsumeOutcomes, o => o.Contains("faulted"));
        Assert.Equal((0, 2), SlowQueue(queuesDuringWork));            // both messages delivered, not yet acked
        Assert.Equal((0, 0), SlowQueue(queuesAfterSettle));           // nothing left over: every delivery was acked
        Assert.Equal((0, 0), SlowQueue(queuesAfterStop));
        static string Timeout(string connections) => connections.Split('\t')[1];
        Assert.Equal(outage == Outage.BrokerFrozenFor40sWith5sHeartbeat ? "5" : "60", Timeout(connectionsBefore)); // negotiated heartbeat
        if (outage == Outage.BrokerFrozenFor20s)
            Assert.Equal(connectionsBefore, connectionsAfter);       // the same connection survived the freeze
        else
            Assert.NotEqual(connectionsBefore, connectionsAfter);    // the connection was replaced
        if (outage == Outage.BrokerFrozenFor20s)
        {
            // The handlers finished while the broker was frozen; the acks were processed (queue 0/0), nothing redelivered.
            Assert.Equal(2, starts.Length);
            Assert.DoesNotContain(starts, s => s.Redelivered);
            Assert.Equal(2, SideEffects.Count);
            Assert.Equal(2, ReceiveOutcomes.Count(o => o.StartsWith("receive+ack ok")));
            Assert.Equal(["ack ok", "ack ok"], Timeline.Select(e => e.Split('@')[0])
                .SkipWhile(e => e != "broker frozen").TakeWhile(e => e != "broker unfrozen").Where(e => e == "ack ok"));
        }
        else
        {
            // Consume returned normally, the ack failed on the closed channel, the broker redelivered both messages
            // and each handler ran twice: two plain side effects per message.
            Assert.Equal(4, starts.Length);
            Assert.Equal(2, starts.Count(s => s.Redelivered));
            Assert.Equal(4, SideEffects.Count);
            Assert.Equal(2, IdempotentSideEffects.Count);
            Assert.Equal(2, ReceiveOutcomes.Count(o => o.StartsWith("receive fault")));
        }
    }
}
