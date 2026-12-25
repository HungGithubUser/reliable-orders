using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// Two RabbitMQ 4.1 brokers: the stock image, and the same image with the rabbitmq_delayed_message_exchange plugin
// (4.1.0, downloaded from its GitHub release and enabled at start). Shared by every case below.
public sealed class PoisonBrokers : IAsyncLifetime
{
    const string PluginUrl =
        "https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/rabbitmq_delayed_message_exchange-4.1.0.ez";
    // SHA-256 of that file as downloaded on 2026-12-17 (42028 bytes); the release lists no digest of its own.
    const string PluginSha256 = "567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87";

    public RabbitMqContainer Plain { get; } = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    public RabbitMqContainer WithPlugin { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        using var http = new HttpClient();
        var plugin = await http.GetByteArrayAsync(PluginUrl);
        var sha256 = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(plugin));
        if (sha256 != PluginSha256) throw new InvalidOperationException($"Plugin download has SHA-256 {sha256}, expected {PluginSha256}");
        WithPlugin = new RabbitMqBuilder("rabbitmq:4.1-alpine")
            .WithResourceMapping(plugin, "/opt/rabbitmq/plugins/rabbitmq_delayed_message_exchange-4.1.0.ez")
            .WithResourceMapping(Encoding.ASCII.GetBytes("[rabbitmq_prometheus,rabbitmq_delayed_message_exchange]."), "/etc/rabbitmq/enabled_plugins")
            .Build();
        await Task.WhenAll(Plain.StartAsync(), WithPlugin.StartAsync());
    }

    public async Task DisposeAsync()
    {
        await Plain.DisposeAsync();
        await WithPlugin.DisposeAsync();
    }
}

// What does MassTransit 8.5.13 do with a message whose handler throws, on a real RabbitMQ 4.1?
// One receive endpoint per case, ConcurrentMessageLimit = 1. Three messages are published back to back, in this order:
//   P: poison, always throws (InvalidOperationException; ArgumentException in the Ignore case);
//   T: transient, throws on its first two calls, then succeeds;
//   O: ok, never throws.
// Every handler call is recorded with its time, GetRetryAttempt() and the MT-Redelivery-Count header. The queue's
// ready/unacked counts are sampled with rabbitmqctl while it runs (each sample has the time its call started and the time
// it returned); its ready count is also read every 50 ms with RabbitMQ.Client, which stays quick on a busy machine. The
// <queue>_error queue is polled with RabbitMQ.Client and, at the end, every message in it is read with basic.get so its
// headers can be printed.
public sealed class MassTransitPoisonMessageRetryTests(PoisonBrokers brokers, ITestOutputHelper output) : IClassFixture<PoisonBrokers>
{
    public enum Config
    {
        Defaults,                       // nothing configured
        RetryInterval3x1s,              // UseMessageRetry(r => r.Interval(3, 1 s))
        RetryExponential4,              // UseMessageRetry(r => r.Exponential(4, 200 ms, 3 s, 400 ms))
        RetryInterval3x1sIgnoreArgument,// same as RetryInterval3x1s plus r.Ignore<ArgumentException>(); P throws ArgumentException
        RetryInterval3x1sHandleTimeout, // same as RetryInterval3x1s plus r.Handle<TimeoutException>() only
        DelayedRedelivery1s2sPlusRetry1,    // UseDelayedRedelivery(Intervals(1 s, 2 s)) + UseMessageRetry(Immediate(1)), plugin broker
        ScheduledRedelivery1s2sPlusRetry1,  // UseDelayedMessageScheduler + UseScheduledRedelivery(Intervals(1 s, 2 s)) + Immediate(1), plugin broker
        DelayedRedeliveryWithoutPlugin,     // DelayedRedelivery1s2sPlusRetry1 on the stock broker (no plugin)
    }

    public record Work(string Id, string Kind);

    static Stopwatch Clock = Stopwatch.StartNew();
    static readonly ConcurrentQueue<string> Calls = new();            // "P@0.0s r0 d0 id3d6d R": retry attempt, MT-Redelivery-Count, MessageId part, broker redelivered flag
    static readonly ConcurrentQueue<(string Id, double At, int Retry, int Redelivery, Guid MessageId, bool Redelivered)> Records = new();
    static readonly ConcurrentDictionary<string, int> CallCount = new();
    static readonly ConcurrentDictionary<string, string> Succeeded = new();
    static readonly ConcurrentQueue<string> Warnings = new();
    static long _lastActivityTicks;

    static double Seconds() => Clock.Elapsed.TotalSeconds;
    static string Now() => $"{Seconds():0.0}s";
    static void Touch() => Interlocked.Exchange(ref _lastActivityTicks, Clock.ElapsedTicks);
    static TimeSpan Quiet() => TimeSpan.FromSeconds((Clock.ElapsedTicks - Interlocked.Read(ref _lastActivityTicks)) / (double)Stopwatch.Frequency);

    public sealed class WorkConsumer : IConsumer<Work>
    {
        public Task Consume(ConsumeContext<Work> context)
        {
            var m = context.Message;
            var n = CallCount.AddOrUpdate(m.Id, 1, (_, c) => c + 1);
            var redeliveries = context.Headers.Get<int>("MT-Redelivery-Count") ?? 0;
            var flags = context.ReceiveContext.Redelivered ? " R" : "";
            Records.Enqueue((m.Id, Seconds(), context.GetRetryAttempt(), redeliveries, context.MessageId!.Value, context.ReceiveContext.Redelivered));
            Calls.Enqueue($"{m.Id}@{Now()} r{context.GetRetryAttempt()} d{redeliveries} id{context.MessageId.ToString()!.Split('-')[3]}{flags}");
            Touch();
            switch (m.Kind)
            {
                case "poison": throw new InvalidOperationException($"{m.Id} always fails");
                case "argument": throw new ArgumentException($"{m.Id} always fails");
                case "transient" when n <= 2: throw new InvalidOperationException($"{m.Id} fails on call {n}");
            }
            Succeeded.TryAdd(m.Id, Now());
            return Task.CompletedTask;
        }
    }

    sealed class LogCollector : ILoggerProvider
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
                Warnings.Enqueue($"{logLevel} {Short(formatter(state, exception))}{(exception is null ? "" : $" ({exception.GetType().Name}: {Short(exception.Message)})")}@{Now()}");
            }
        }
    }

    static string Short(string s) { s = s.Split('\n')[0].Trim(); return s.Length > 140 ? s[..140] + "..." : s; }

    static async Task<string> Ctl(RabbitMqContainer rabbit, params string[] args)
    {
        var r = await rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", .. args]);
        var text = string.Join("; ", r.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        return r.ExitCode == 0 ? text : $"exit {r.ExitCode}: {Short(r.Stderr)}";
    }

    static string HeaderText(object? v) => v switch
    {
        byte[] b => Encoding.UTF8.GetString(b),
        AmqpTimestamp t => t.UnixTime.ToString(),
        null => "null",
        _ => v.ToString() ?? ""
    };

    [Theory]
    [InlineData(Config.Defaults)]
    [InlineData(Config.RetryInterval3x1s)]
    [InlineData(Config.RetryExponential4)]
    [InlineData(Config.RetryInterval3x1sIgnoreArgument)]
    [InlineData(Config.RetryInterval3x1sHandleTimeout)]
    [InlineData(Config.DelayedRedelivery1s2sPlusRetry1)]
    [InlineData(Config.ScheduledRedelivery1s2sPlusRetry1)]
    [InlineData(Config.DelayedRedeliveryWithoutPlugin)]
    public async Task Poison_and_transient_messages(Config config)
    {
        Calls.Clear(); Records.Clear(); CallCount.Clear(); Succeeded.Clear(); Warnings.Clear();
        var rabbit = config == Config.DelayedRedeliveryWithoutPlugin ? brokers.Plain : brokers.WithPlugin;
        var queue = $"mpm-{config}";
        var errorQueue = queue + "_error";
        var poisonKind = config == Config.RetryInterval3x1sIgnoreArgument ? "argument" : "poison";

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning).AddProvider(new LogCollector()));
        services.AddMassTransit(x =>
        {
            if (config == Config.ScheduledRedelivery1s2sPlusRetry1) x.AddDelayedMessageScheduler();
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(rabbit.GetConnectionString()));
                if (config == Config.ScheduledRedelivery1s2sPlusRetry1) cfg.UseDelayedMessageScheduler();
                cfg.ReceiveEndpoint(queue, e =>
                {
                    e.ConcurrentMessageLimit = 1;
                    switch (config)
                    {
                        case Config.RetryInterval3x1s:
                            e.UseMessageRetry(r => r.Interval(3, TimeSpan.FromSeconds(1)));
                            break;
                        case Config.RetryExponential4:
                            e.UseMessageRetry(r => r.Exponential(4, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(3), TimeSpan.FromMilliseconds(400)));
                            break;
                        case Config.RetryInterval3x1sIgnoreArgument:
                            e.UseMessageRetry(r => { r.Interval(3, TimeSpan.FromSeconds(1)); r.Ignore<ArgumentException>(); });
                            break;
                        case Config.RetryInterval3x1sHandleTimeout:
                            e.UseMessageRetry(r => { r.Interval(3, TimeSpan.FromSeconds(1)); r.Handle<TimeoutException>(); });
                            break;
                        case Config.DelayedRedelivery1s2sPlusRetry1:
                        case Config.DelayedRedeliveryWithoutPlugin:
                            e.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2)));
                            e.UseMessageRetry(r => r.Immediate(1));
                            break;
                        case Config.ScheduledRedelivery1s2sPlusRetry1:
                            e.UseScheduledRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2)));
                            e.UseMessageRetry(r => r.Immediate(1));
                            break;
                    }
                    e.Consumer<WorkConsumer>();
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        var busControl = provider.GetRequiredService<IBusControl>();
        await busControl.StartAsync();
        var bus = provider.GetRequiredService<IBus>();
        var prefetch = await Ctl(rabbit, "list_consumers", "queue_name", "prefetch_count");

        var factory = new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) };
        await using var connection = await factory.CreateConnectionAsync();
        var channel = await connection.CreateChannelAsync();

        Clock = Stopwatch.StartNew();
        Touch();
        var warningsAtStart = Warnings.Count;
        await bus.Publish(new Work("P", poisonKind));
        await bus.Publish(new Work("T", "transient"));
        await bus.Publish(new Work("O", "ok"));
        var publishedAt = Seconds();   // Publish waits for the broker's confirm: from here on all three are in the queue or with the consumer

        // Sample the main queue with rabbitmqctl in the background. Each call starts a new process: a few hundred ms on a
        // quiet machine, several seconds on a busy one. So every sample keeps the time its call started and the time it
        // returned; the printed line shows a value when it changes, as "ready/unacked@started..returned".
        using var stopSampling = new CancellationTokenSource();
        var samples = new List<string>();
        var ctlSamples = new List<(double From, double To, string Value)>();
        var sampler = Task.Run(async () =>
        {
            while (!stopSampling.IsCancellationRequested)
            {
                var (started, t) = (Seconds(), Now());
                var line = (await Ctl(rabbit, "list_queues", "name", "messages_ready", "messages_unacknowledged"))
                    .Split("; ").Select(l => l.Split('\t')).FirstOrDefault(p => p[0] == queue);
                if (line is { Length: 3 })
                {
                    var value = $"{line[1]}/{line[2]}";
                    lock (samples)
                    {
                        ctlSamples.Add((started, Seconds(), value));
                        if (samples.Count == 0 || !samples[^1].StartsWith(value + "@")) samples.Add($"{value}@{t}..{Now()}");
                    }
                }
            }
        });

        // Poll the error queue; record when its depth goes up. Settle when every message has succeeded or is in the
        // error queue and nothing has happened for 3 s, or after 25 s (32 s without the plugin).
        // In the same loop, read the main queue's ready count over the open channel (queue.declare-ok counts ready
        // messages only, not unacked ones).
        var errorArrivals = new List<string>();
        var readySamples = new List<(double From, double To, uint Ready)>();
        var errorDepth = 0;
        var settleLimit = config == Config.DelayedRedeliveryWithoutPlugin ? 32 : 25;
        while (Seconds() < settleLimit)
        {
            uint depth = 0;
            try { depth = (await channel.QueueDeclarePassiveAsync(errorQueue)).MessageCount; }
            catch (OperationInterruptedException) { channel = await connection.CreateChannelAsync(); }  // not declared yet
            if (depth > errorDepth) { for (var i = errorDepth; i < depth; i++) errorArrivals.Add(Now()); errorDepth = (int)depth; Touch(); }
            var readFrom = Seconds();
            var ready = (await channel.QueueDeclarePassiveAsync(queue)).MessageCount;
            readySamples.Add((readFrom, Seconds(), ready));
            if (Succeeded.Count + errorDepth >= 3 && Quiet() > TimeSpan.FromSeconds(3)) break;
            await Task.Delay(50);
        }
        var settledSeconds = Seconds();
        var settledAt = $"{settledSeconds:0.0}s";
        stopSampling.Cancel();
        await sampler;
        var queueAfter = await Ctl(rabbit, "list_queues", "name", "messages_ready", "messages_unacknowledged");
        var exchanges = await Ctl(rabbit, "list_exchanges", "name", "type");
        var bindings = await Ctl(rabbit, "list_bindings", "source_name", "destination_name", "destination_kind");
        var consumers = (await Ctl(rabbit, "list_consumers", "queue_name")).Split("; ").Count(l => l == queue);

        // Read every message in the error queue.
        var errors = new List<(string Id, Dictionary<string, string> Headers)>();
        while (errorDepth > 0 && await channel.BasicGetAsync(errorQueue, autoAck: true) is { } got)
        {
            using var doc = JsonDocument.Parse(got.Body.ToArray());
            var id = doc.RootElement.GetProperty("message").GetProperty("id").GetString()!;
            var headers = (got.BasicProperties.Headers ?? new Dictionary<string, object?>())
                .ToDictionary(h => h.Key, h => HeaderText(h.Value));
            errors.Add((id, headers));
        }
        var stopClock = Stopwatch.StartNew();
        var stopResult = "stopped";
        try { await busControl.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(config == Config.DelayedRedeliveryWithoutPlugin ? 5 : 15)).Token); }
        catch (OperationCanceledException) { stopResult = "stop cancelled"; }
        stopResult += $" in {stopClock.Elapsed.TotalSeconds:0.0} s";
        // Each endpoint's queue stays bound to the Work exchange; delete it so later cases do not fan out into it.
        if (!channel.IsOpen) channel = await connection.CreateChannelAsync();
        await channel.QueueDeleteAsync(queue);

        var warnings = Warnings.Skip(warningsAtStart).ToArray();
        output.WriteLine($"Case {config} (queue {queue}, prefetch {prefetch.Replace("\t", " ")}):");
        output.WriteLine($"  calls:          P={CallCount.GetValueOrDefault("P")} T={CallCount.GetValueOrDefault("T")} O={CallCount.GetValueOrDefault("O")}{(config == Config.DelayedRedeliveryWithoutPlugin ? $" (P={Records.Count(r => r.Id == "P" && r.At <= settledSeconds)} up to settled@{settledAt}; the rest came during the queue reads and the bus stop after it)" : "")}");
        output.WriteLine($"  call timeline:  {string.Join("; ", Calls)}");
        output.WriteLine($"  succeeded:      {(Succeeded.IsEmpty ? "none" : string.Join(", ", Succeeded.OrderBy(s => s.Value).Select(s => $"{s.Key}@{s.Value}")))}");
        output.WriteLine($"  error queue:    {errors.Count} [{string.Join(", ", errors.Select((e, i) => $"{e.Id}@{(i < errorArrivals.Count ? errorArrivals[i] : "?")}"))}] settled@{settledAt}");
        output.WriteLine($"  queue samples:  ready/unacked {string.Join(", ", samples)}");
        output.WriteLine($"  queue after:    {string.Join("; ", queueAfter.Split("; ").Where(l => l.StartsWith(queue)).Select(l => l.Replace("\t", " ")))}");
        output.WriteLine($"  exchanges:      {string.Join("; ", exchanges.Split("; ").Where(l => l.Contains(queue) || l.Contains("delay") || l.Contains("Fault")).Select(l => l.Replace("\t", " ")))}");
        output.WriteLine($"  consumers:      {consumers} on {queue} after settle; bus {stopResult}");
        output.WriteLine($"  bindings:       {string.Join("; ", bindings.Split("; ").Where(l => l.Contains(queue)).Select(l => l.Replace("\t", " ")))}");
        foreach (var (id, h) in errors)
        {
            string H(string k) => h.TryGetValue(k, out var v) ? Short(v) : "absent";
            output.WriteLine($"  error {id} headers ({h.Count}): {string.Join(", ", h.Keys.Order())}");
            output.WriteLine($"  error {id} values: MT-Reason={H("MT-Reason")} | ExceptionType={H("MT-Fault-ExceptionType")} | Message={H("MT-Fault-Message")} | RetryCount={H("MT-Fault-RetryCount")} | FaultRedeliveryCount={H("MT-Fault-RedeliveryCount")} | MT-Redelivery-Count={H("MT-Redelivery-Count")} | ConsumerType={H("MT-Fault-ConsumerType")} | InputAddress={H("MT-Fault-InputAddress")} | MTVersion={H("MT-Host-MassTransitVersion")} | StackTrace chars={(h.TryGetValue("MT-Fault-StackTrace", out var st) ? st.Length : 0)}");
        }
        output.WriteLine($"  warnings/errors: {warnings.Length}{(warnings.Length == 0 ? "" : " | " + string.Join(" | ", warnings.Take(6)))}");

        // What was measured, case by case.
        // Without the plugin the cycle never ends, so only the calls before the queue reads count: see that case below.
        var records = Records.Where(r => config != Config.DelayedRedeliveryWithoutPlugin || r.At <= settledSeconds).ToArray();
        int Count(string id) => records.Count(r => r.Id == id);
        double First(string id) => records.First(r => r.Id == id).At;
        double Last(string id) => records.Last(r => r.Id == id).At;
        string[] ErrorIds() => errors.Select(e => e.Id).ToArray();
        string Header(string id, string key) => errors.Single(e => e.Id == id).Headers.GetValueOrDefault(key, "absent");
        double ErrorAt(int i) => double.Parse(errorArrivals[i].TrimEnd('s'), System.Globalization.CultureInfo.InvariantCulture);
        var (pCalls, tCalls, oCalls) = (Count("P"), Count("T"), Count("O"));

        // "0 ready and 3 unacked during P's retries", for the in-memory retry cases. The window runs from the third
        // confirmed publish to P's last call; the caller has already asserted that T (and so O) starts after that call.
        //  - RabbitMQ.Client: every read that lies inside the window shows 0 ready, and at least one of them was made
        //    after P's first retry. In that window none of the three has been acked or moved: P is still being
        //    retried, T and O have not been handled. So 0 ready means the consumer holds all three unacked.
        //  - rabbitmqctl: every call that started and returned inside the window shows 0 ready and 3 unacked. On a busy
        //    machine there may be no such call (one call can take longer than P's retries); the count is printed.
        // A sample that only started inside the window proves nothing: it can show the queue after P has gone.
        void AssertAllThreeHeldDuringPoisonRetries()
        {
            var (start, end) = (publishedAt, Last("P"));
            var firstRetry = records.Where(r => r.Id == "P").ElementAt(1).At;
            var readyInside = readySamples.Where(s => s.From >= start && s.To <= end).ToArray();
            var ctlInside = ctlSamples.Where(s => s.From >= start && s.To <= end).ToArray();
            output.WriteLine($"  during P's retries ({start:0.0}s to {end:0.0}s): {readyInside.Length} reads over AMQP, highest ready count {(readyInside.Length == 0 ? "none" : readyInside.Max(s => s.Ready).ToString())}; {ctlInside.Length} rabbitmqctl samples [{string.Join(", ", ctlInside.Select(s => s.Value).Distinct())}]");
            Assert.Contains(readyInside, s => s.From >= firstRetry);
            Assert.All(readyInside, s => Assert.Equal(0u, s.Ready));
            Assert.All(ctlInside, s => Assert.Equal("0/3", s.Value));
        }

        if (config != Config.DelayedRedeliveryWithoutPlugin)
        {
            Assert.Equal(1, oCalls);
            Assert.Equal(1, consumers);
            Assert.StartsWith("stopped", stopResult);
            Assert.All(errors, e => Assert.Equal("fault", e.Headers["MT-Reason"]));
            Assert.All(errors, e => Assert.Equal("8.5.13.0", e.Headers["MT-Host-MassTransitVersion"]));
            Assert.All(errors, e => Assert.NotEmpty(e.Headers["MT-Fault-StackTrace"]));
            Assert.All(errors, e => Assert.False(e.Headers.ContainsKey("MT-Fault-RedeliveryCount")));
        }
        switch (config)
        {
            case Config.Defaults:
            case Config.RetryInterval3x1sHandleTimeout:
                // One call each; P and the transient T both land in the error queue within a fraction of a second.
                Assert.Equal((1, 1, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P", "T"], ErrorIds());
                Assert.True(ErrorAt(1) < 1, errorArrivals[1]);
                string[] expected = ["MT-Fault-ConsumerType", "MT-Fault-ExceptionType", "MT-Fault-InputAddress", "MT-Fault-Message",
                    "MT-Fault-MessageType", "MT-Fault-StackTrace", "MT-Fault-Timestamp", "MT-Host-Assembly", "MT-Host-AssemblyVersion",
                    "MT-Host-FrameworkVersion", "MT-Host-MachineName", "MT-Host-MassTransitVersion", "MT-Host-OperatingSystemVersion",
                    "MT-Host-ProcessId", "MT-Host-ProcessName", "MT-Reason", "x-dotnet-pub-seq-no"];
                Assert.All(errors, e => Assert.Equal(expected, e.Headers.Keys.Order().ToArray()));
                Assert.Equal("System.InvalidOperationException", Header("P", "MT-Fault-ExceptionType"));
                Assert.Equal("P always fails", Header("P", "MT-Fault-Message"));
                Assert.Equal("T fails on call 1", Header("T", "MT-Fault-Message"));
                break;

            case Config.RetryInterval3x1s:
                // 1 + 3 calls for P, 1 s apart. With ConcurrentMessageLimit = 1, T does not start until P has given up:
                // T and O are delivered (unacked) but wait about 3 s. T then succeeds on its third call.
                Assert.Equal((4, 3, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P"], ErrorIds());
                Assert.Equal("3", Header("P", "MT-Fault-RetryCount"));
                Assert.InRange(Last("P") - First("P"), 2.9, 3.5);
                Assert.True(First("T") >= Last("P"));
                Assert.InRange(ErrorAt(0), 2.9, 4);
                AssertAllThreeHeldDuringPoisonRetries();
                Assert.Equal(["O", "T"], Succeeded.Keys.Order().ToArray());
                break;

            case Config.RetryExponential4:
                Assert.Equal((5, 3, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P"], ErrorIds());
                Assert.Equal("4", Header("P", "MT-Fault-RetryCount"));
                Assert.InRange(Last("P") - First("P"), 3, 12);          // randomised intervals; measured 5.8 to 7.6 s over eight runs
                Assert.True(First("T") >= Last("P"));
                AssertAllThreeHeldDuringPoisonRetries();
                break;

            case Config.RetryInterval3x1sIgnoreArgument:
                // The ignored ArgumentException skips retry: one call, error queue at once. T still gets its retries.
                Assert.Equal((1, 3, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P"], ErrorIds());
                Assert.Equal("System.ArgumentException", Header("P", "MT-Fault-ExceptionType"));
                Assert.Equal("absent", Header("P", "MT-Fault-RetryCount"));
                Assert.True(ErrorAt(0) < 1, errorArrivals[0]);
                break;

            case Config.DelayedRedelivery1s2sPlusRetry1:
            case Config.ScheduledRedelivery1s2sPlusRetry1:
                // (1 + 1 retry) x (1 + 2 redeliveries) = 6 calls for P. During the delays the message is not in the queue:
                // T and O are handled at once, and T succeeds on its first redelivery.
                Assert.Equal((6, 3, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P"], ErrorIds());
                Assert.Equal([0, 0, 1, 1, 2, 2], records.Where(r => r.Id == "P").Select(r => r.Redelivery).ToArray());
                Assert.Equal([0, 1, 0, 1, 0, 1], records.Where(r => r.Id == "P").Select(r => r.Retry).ToArray());
                Assert.Equal("2", Header("P", "MT-Redelivery-Count"));
                Assert.Equal("2", Header("P", "MT-Fault-RetryCount"));
                // O does not wait behind P: it is handled before P's first redelivery comes back (the order of the calls,
                // which does not depend on how long the three publishes took), and within 1 s of P's first call, which
                // is less than the shortest redelivery delay.
                Assert.True(Array.FindIndex(records, r => r.Id == "O") < Array.FindIndex(records, r => r.Id == "P" && r.Redelivery == 1),
                    $"O first call at {First("O"):0.0}s, P first redelivered at {records.First(r => r.Id == "P" && r.Redelivery == 1).At:0.0}s");
                Assert.True(First("O") - First("P") < 1, $"O first call at {First("O"):0.0}s, P at {First("P"):0.0}s");
                Assert.Equal(1, records.Last(r => r.Id == "T").Redelivery);
                Assert.InRange(Last("P") - First("P"), 2.9, 3.6);
                Assert.Contains("x-delay", errors[0].Headers.Keys);
                Assert.DoesNotContain(records, r => r.Redelivered);    // nothing came back through a broker requeue
                Assert.Contains(exchanges.Split("; "), l => l == $"{queue}_delay\tx-delayed-message");
                // Delayed redelivery re-sends the same MessageId; scheduled redelivery gives every copy a new one.
                var pIds = records.Where(r => r.Id == "P").Select(r => r.MessageId).Distinct().Count();
                if (config == Config.DelayedRedelivery1s2sPlusRetry1)
                    Assert.Equal(1, pIds);
                else
                {
                    Assert.Equal(3, pIds);
                    Assert.Contains("MT-Scheduling-TokenId", errors[0].Headers.Keys);
                    Assert.Contains("MT-OriginalMessageId", errors[0].Headers.Keys);
                }
                break;

            case Config.DelayedRedeliveryWithoutPlugin:
                // Without the plugin, declaring the x-delayed-message exchange fails (406 unknown exchange type), the
                // channel closes, the message goes back to the queue, and the endpoint stops consuming. Later P is
                // delivered again (redelivered flag set) and the same thing happens. T and O are never handled.
                //
                // "Later" is usually 1 s or 21 s, and both are right. MassTransit waits 1 s before it starts the endpoint
                // again, but only after the failed delivery has ended. That delivery usually opens a new channel to
                // publish the Fault event for P. RabbitMQ.Client cannot read the broker's answer: its receive loop is
                // still closing the old channel, and that waits for the same delivery. The two wait for each other
                // until the ContinuationTimeout (20 s in MassTransit): 20 + 1 = 21 s. If the delivery ends without
                // opening a channel, only the 1 s is left. With a ContinuationTimeout of 5 s the rounds came 6 s apart.
                // One run on GitHub had 8.0 s, for a reason we did not find. So the test checks that P comes back, not after how long.
                //
                // All calls counted here are from the 32 s window. The cycle goes on during the rabbitmqctl calls and the bus stop
                // after it. On a busy machine those calls take 10 s, and the stop then met the next start of the endpoint: a bus that is
                // stopping handled all three messages over and over (thousands of calls), T and O included.
                Assert.Equal(0, tCalls + oCalls);
                Assert.Empty(errors);
                // Two calls per round (Immediate(1)), and at least two rounds. Every round after the first is redelivered.
                Assert.True(pCalls >= 4, $"{pCalls} calls in the window");
                Assert.Equal(0, pCalls % 2);
                Assert.Equal(pCalls - 2, records.Count(r => r.Redelivered));
                var rounds = records.Where(r => r.Retry == 0).Select(r => r.At).ToArray();
                var gaps = rounds.Zip(rounds.Skip(1), (a, b) => b - a).ToArray();
                output.WriteLine($"  between rounds: {string.Join(", ", gaps.Select(g => $"{g:0.0}s"))}");
                Assert.All(gaps, g => Assert.True(g is >= 0.9 and < 30, $"{g:0.0} s between two rounds"));
                Assert.Contains(warnings, w => w.Contains("unknown exchange type"));
                Assert.Equal(0, consumers);
                Assert.Contains(queueAfter.Split("; "), l => l == $"{queue}\t3\t0");
                break;
        }
    }
}
