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
// ready/unacked counts are sampled with rabbitmqctl while it runs; the <queue>_error queue is polled with RabbitMQ.Client
// and, at the end, every message in it is read with basic.get so its headers can be printed.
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

        // Sample the main queue with rabbitmqctl in the background (each call takes a few hundred ms).
        using var stopSampling = new CancellationTokenSource();
        var samples = new List<string>();
        var sampler = Task.Run(async () =>
        {
            while (!stopSampling.IsCancellationRequested)
            {
                var t = Now();
                var line = (await Ctl(rabbit, "list_queues", "name", "messages_ready", "messages_unacknowledged"))
                    .Split("; ").Select(l => l.Split('\t')).FirstOrDefault(p => p[0] == queue);
                if (line is { Length: 3 })
                {
                    var value = $"{line[1]}/{line[2]}";
                    lock (samples)
                        if (samples.Count == 0 || !samples[^1].StartsWith(value + "@")) samples.Add($"{value}@{t}");
                }
            }
        });

        // Poll the error queue; record when its depth goes up. Settle when every message has succeeded or is in the
        // error queue and nothing has happened for 3 s, or after 25 s (32 s without the plugin).
        var errorArrivals = new List<string>();
        var errorDepth = 0;
        var settleLimit = config == Config.DelayedRedeliveryWithoutPlugin ? 32 : 25;
        while (Seconds() < settleLimit)
        {
            uint depth = 0;
            try { depth = (await channel.QueueDeclarePassiveAsync(errorQueue)).MessageCount; }
            catch (OperationInterruptedException) { channel = await connection.CreateChannelAsync(); }  // not declared yet
            if (depth > errorDepth) { for (var i = errorDepth; i < depth; i++) errorArrivals.Add(Now()); errorDepth = (int)depth; Touch(); }
            if (Succeeded.Count + errorDepth >= 3 && Quiet() > TimeSpan.FromSeconds(3)) break;
            await Task.Delay(50);
        }
        var settledAt = Now();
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
        output.WriteLine($"  calls:          P={CallCount.GetValueOrDefault("P")} T={CallCount.GetValueOrDefault("T")} O={CallCount.GetValueOrDefault("O")}");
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
        var records = Records.ToArray();
        int Count(string id) => records.Count(r => r.Id == id);
        double First(string id) => records.First(r => r.Id == id).At;
        double Last(string id) => records.Last(r => r.Id == id).At;
        string[] ErrorIds() => errors.Select(e => e.Id).ToArray();
        string Header(string id, string key) => errors.Single(e => e.Id == id).Headers.GetValueOrDefault(key, "absent");
        double ErrorAt(int i) => double.Parse(errorArrivals[i].TrimEnd('s'), System.Globalization.CultureInfo.InvariantCulture);
        var (pCalls, tCalls, oCalls) = (Count("P"), Count("T"), Count("O"));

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
                Assert.Contains(samples, s => s.StartsWith("0/3@"));   // all three held unacked during P's retries
                Assert.Equal(["O", "T"], Succeeded.Keys.Order().ToArray());
                break;

            case Config.RetryExponential4:
                Assert.Equal((5, 3, 1), (pCalls, tCalls, oCalls));
                Assert.Equal(["P"], ErrorIds());
                Assert.Equal("4", Header("P", "MT-Fault-RetryCount"));
                Assert.InRange(Last("P") - First("P"), 3, 12);          // randomised intervals; measured 5.8 to 7.6 s over eight runs
                Assert.True(First("T") >= Last("P"));
                Assert.Contains(samples, s => s.StartsWith("0/3@"));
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
                Assert.True(First("O") < 0.5, $"O first call at {First("O"):0.0}s");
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
                // channel closes, the message goes back to the queue, and the endpoint stops consuming. About 21 s later
                // P is delivered again (redelivered flag set) and the same thing happens. T and O are never handled.
                Assert.Equal(0, tCalls + oCalls);
                Assert.Empty(errors);
                Assert.Empty(Succeeded);
                // Two calls per round (Immediate(1)). Locally the 32 s window held two rounds (4 calls); on a slow CI
                // runner (run 49973257188) a third round fell inside it (6 calls). Every round after the first is redelivered.
                Assert.Contains(pCalls, new[] { 4, 6 });
                Assert.Equal(pCalls - 2, records.Count(r => r.Redelivered));
                Assert.InRange(records.First(r => r.Redelivered).At, 15, 30);
                Assert.Contains(warnings, w => w.Contains("unknown exchange type"));
                Assert.Equal(0, consumers);
                Assert.Contains(queueAfter.Split("; "), l => l == $"{queue}\t3\t0");
                break;
        }
    }
}
