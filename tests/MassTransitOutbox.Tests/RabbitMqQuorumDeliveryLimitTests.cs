using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// RabbitMQ quorum queues have a delivery limit (default 20 since RabbitMQ 4.0). What happens to one message whose
// consumer keeps failing before it acks? Run against RabbitMQ 4.1 and 4.4 (4.3 changed what counts towards the limit).
// Raw RabbitMQ.Client 7: one message on a quorum queue, a consumer with prefetch 1 that, on every delivery, either closes
// its channel, aborts its connection, nacks with requeue=true or rejects with requeue=true. Never acks. Each delivery's
// redelivered flag and x-delivery-count header are recorded. Without a dead-letter exchange, with one (at-most-once, the
// default strategy) and with at-least-once (needs overflow reject-publish). Nack/reject loops stop at 60 deliveries.
// MassTransit 8.5.13: a quorum receive endpoint (e.SetQuorumQueue()), with a consumer that throws, and with a consumer
// whose connection is closed by the broker (rabbitmqctl close_all_connections) while it is handling the message.
public sealed class RabbitMqQuorumDeliveryLimitTests(RabbitMqQuorumDeliveryLimitTests.Brokers brokers, ITestOutputHelper output)
    : IClassFixture<RabbitMqQuorumDeliveryLimitTests.Brokers>
{
    public sealed class Brokers : IAsyncLifetime
    {
        public readonly RabbitMqContainer V41 = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
        public readonly RabbitMqContainer V44 = new RabbitMqBuilder("rabbitmq:4.4-alpine").Build();
        public RabbitMqContainer For(string version) => version == "4.1" ? V41 : V44;
        public Task InitializeAsync() => Task.WhenAll(V41.StartAsync(), V44.StartAsync());
        public async Task DisposeAsync() { await V41.DisposeAsync(); await V44.DisposeAsync(); }
    }

    public enum Failure { ChannelClose, ConnectionAbort, NackRequeue, RejectRequeue }
    public enum DeadLetter { None, AtMostOnce, AtLeastOnce }

    const int Cap = 60;
    static readonly TimeSpan Quiet = TimeSpan.FromSeconds(2);

    record Delivery(bool Redelivered, string DeliveryCount);

    static string Short(string s) { s = s.Split('\n')[0].Trim(); return s.Length > 160 ? s[..160] + "..." : s; }

    static string Format(object? v) => v switch
    {
        null => "null",
        byte[] b => Encoding.UTF8.GetString(b),
        string s => s,
        AmqpTimestamp => "(time)",
        IDictionary<string, object?> d => "{" + string.Join(", ", d.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}={Format(kv.Value)}")) + "}",
        IEnumerable e => "[" + string.Join(", ", e.Cast<object?>().Select(Format)) + "]",
        _ => v.ToString() ?? "",
    };

    async Task<string> Ctl(RabbitMqContainer rabbit, params string[] args)
    {
        var r = await rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", .. args]);
        var text = string.Join("; ", r.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        return (r.ExitCode == 0 ? text : $"exit {r.ExitCode}: {Short(r.Stderr)}").Replace("->", "to").Replace("\t", " ");
    }

    // "name type ready unacked" for the given queues.
    async Task<Dictionary<string, (string Type, int Ready, int Unacked)>> Queues(RabbitMqContainer rabbit, params string[] names)
    {
        var text = await Ctl(rabbit, "list_queues", "name", "type", "messages_ready", "messages_unacknowledged");
        var result = new Dictionary<string, (string, int, int)>();
        foreach (var line in text.Split("; "))
        {
            var p = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (p.Length == 4 && names.Contains(p[0])) result[p[0]] = (p[1], int.Parse(p[2]), int.Parse(p[3]));
        }
        return result;
    }

    // Ready count straight from the queue (passive declare, answered by the queue itself); null if the queue does not exist.
    static async Task<uint?> PassiveReady(IConnection connection, string name)
    {
        try { await using var ch = await connection.CreateChannelAsync(); return (await ch.QueueDeclarePassiveAsync(name)).MessageCount; }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException) { return null; }
    }

    // rabbitmqctl's message counts for quorum queues can lag; poll (up to 10 s) until they agree with the queues themselves.
    async Task<(Dictionary<string, (string Type, int Ready, int Unacked)> Ctl, string Passive)> Settled(RabbitMqContainer rabbit, IConnection connection, params string[] names)
    {
        var passive = new Dictionary<string, uint?>();
        foreach (var n in names) passive[n] = await PassiveReady(connection, n);
        var sw = Stopwatch.StartNew();
        Dictionary<string, (string Type, int Ready, int Unacked)> q;
        do
        {
            q = await Queues(rabbit, names);
            if (names.All(n => passive[n] is null ? !q.ContainsKey(n) : q.TryGetValue(n, out var v) && v.Ready == passive[n] && v.Unacked == 0)) break;
            await Task.Delay(500);
        } while (sw.Elapsed < TimeSpan.FromSeconds(10));
        return (q, string.Join(", ", names.Select(n => $"{n} {(passive[n] is { } c ? c.ToString() : "does not exist")}")));
    }

    static async Task<string> Version(RabbitMqContainer rabbit) => (await rabbit.ExecAsync(["rabbitmqctl", "version"])).Stdout.Trim();

    static string Show(Dictionary<string, (string Type, int Ready, int Unacked)> q) =>
        string.Join(", ", q.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key} ({kv.Value.Type}) ready {kv.Value.Ready} unacked {kv.Value.Unacked}"));

    static Delivery Record(BasicDeliverEventArgs ea)
    {
        object? count = null;
        ea.BasicProperties.Headers?.TryGetValue("x-delivery-count", out count);
        return new Delivery(ea.Redelivered, count is null ? "none" : Format(count));
    }

    static string Summarise(IReadOnlyList<Delivery> d) =>
        d.Count == 0 ? "none" :
        string.Join(", ", d.Select((x, i) => (x, i)).Where(t => t.i < 3 || t.i >= d.Count - 3)
            .Select(t => $"#{t.i + 1} redelivered={t.x.Redelivered} x-delivery-count={t.x.DeliveryCount}"));

    [Theory]
    [InlineData("4.1", Failure.ChannelClose, DeadLetter.None)]
    [InlineData("4.1", Failure.ChannelClose, DeadLetter.AtMostOnce)]
    [InlineData("4.1", Failure.ChannelClose, DeadLetter.AtLeastOnce)]
    [InlineData("4.1", Failure.ConnectionAbort, DeadLetter.AtMostOnce)]
    [InlineData("4.1", Failure.NackRequeue, DeadLetter.AtMostOnce)]
    [InlineData("4.1", Failure.RejectRequeue, DeadLetter.AtMostOnce)]
    [InlineData("4.4", Failure.ChannelClose, DeadLetter.None)]
    [InlineData("4.4", Failure.ChannelClose, DeadLetter.AtMostOnce)]
    [InlineData("4.4", Failure.ChannelClose, DeadLetter.AtLeastOnce)]
    [InlineData("4.4", Failure.ConnectionAbort, DeadLetter.AtMostOnce)]
    [InlineData("4.4", Failure.NackRequeue, DeadLetter.AtMostOnce)]
    [InlineData("4.4", Failure.RejectRequeue, DeadLetter.AtMostOnce)]
    public async Task Raw_client_consumer_that_never_acks(string version, Failure failure, DeadLetter deadLetter)
    {
        var rabbit = brokers.For(version);
        var tag = $"{failure}-{deadLetter}".ToLowerInvariant();
        string queue = $"q-{tag}", dlx = $"dlx-{tag}", dlq = $"dlq-{tag}";
        var factory = new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) };
        await using var admin = await factory.CreateConnectionAsync();
        await using var setup = await admin.CreateChannelAsync();

        var args = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
        if (deadLetter != DeadLetter.None)
        {
            await setup.ExchangeDeclareAsync(dlx, ExchangeType.Fanout, durable: true);
            await setup.QueueDeclareAsync(dlq, durable: true, exclusive: false, autoDelete: false);
            await setup.QueueBindAsync(dlq, dlx, "");
            args["x-dead-letter-exchange"] = dlx;
        }
        if (deadLetter == DeadLetter.AtLeastOnce)
        {
            args["x-dead-letter-strategy"] = "at-least-once";
            args["x-overflow"] = "reject-publish";
        }
        await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, arguments: args);
        await setup.BasicPublishAsync("", queue, true, new BasicProperties { Persistent = true, MessageId = "poison-1" }, Encoding.UTF8.GetBytes("poison"));
        for (var i = 0; i < 50 && await PassiveReady(admin, queue) < 1; i++) await Task.Delay(100);

        var deliveries = new List<Delivery>();
        var times = new List<double>();  // seconds on the clock at each delivery, without the test's own waits
        var clock = Stopwatch.StartNew();
        var stoppedAtCap = false;

        if (failure is Failure.ChannelClose or Failure.ConnectionAbort)
        {
            while (deliveries.Count < Cap)
            {
                var connection = failure == Failure.ConnectionAbort ? await factory.CreateConnectionAsync() : admin;
                var channel = await connection.CreateChannelAsync();
                await channel.BasicQosAsync(0, 1, false);
                var got = new TaskCompletionSource<Delivery>(TaskCreationOptions.RunContinuationsAsynchronously);
                var consumer = new AsyncEventingBasicConsumer(channel);
                var at = 0.0;
                consumer.ReceivedAsync += (_, ea) => { at = clock.Elapsed.TotalSeconds; got.TrySetResult(Record(ea)); return Task.CompletedTask; };
                await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
                var arrived = await Task.WhenAny(got.Task, Task.Delay(Quiet)) == got.Task;
                if (arrived) { deliveries.Add(got.Task.Result); times.Add(at); }
                // The failure: give the delivery up without an ack.
                if (failure == Failure.ConnectionAbort) { await connection.AbortAsync(); connection.Dispose(); }
                else { await channel.CloseAsync(); channel.Dispose(); }
                if (!arrived) break;
            }
            stoppedAtCap = deliveries.Count >= Cap;
        }
        else
        {
            var channel = await admin.CreateChannelAsync();
            await channel.BasicQosAsync(0, 1, false);
            var gate = new object();
            var last = Stopwatch.StartNew();
            ulong? heldTag = null;
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                int n;
                lock (gate) { deliveries.Add(Record(ea)); times.Add(clock.Elapsed.TotalSeconds); n = deliveries.Count; last.Restart(); }
                if (n >= Cap) { heldTag = ea.DeliveryTag; return; }  // stop the loop: leave it unacked for the test
                if (failure == Failure.NackRequeue) await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
                else await channel.BasicRejectAsync(ea.DeliveryTag, requeue: true);
            };
            var consumerTag = await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
            while (last.Elapsed < Quiet && heldTag is null && clock.Elapsed < TimeSpan.FromSeconds(30)) await Task.Delay(50);
            await channel.BasicCancelAsync(consumerTag);
            if (heldTag is { } t)
            {
                stoppedAtCap = true;
                await channel.BasicNackAsync(t, multiple: false, requeue: true);  // back to the queue, consumer gone
            }
            await Task.Delay(500);
            await channel.CloseAsync();
        }
        var elapsed = clock.Elapsed.TotalSeconds;
        await Task.Delay(1000);  // let dead-lettering finish

        var names = deadLetter == DeadLetter.None ? new[] { queue } : new[] { queue, dlq };
        var (state, passive) = await Settled(rabbit, admin, names);
        var queueReady = await PassiveReady(admin, queue);
        var dlqReady = deadLetter == DeadLetter.None ? null : await PassiveReady(admin, dlq);  // before the get below takes it
        string dlqMessage = "no dead-letter queue";
        if (deadLetter != DeadLetter.None)
        {
            var get = await setup.BasicGetAsync(dlq, autoAck: true);
            dlqMessage = get is null ? "empty" :
                $"body={Encoding.UTF8.GetString(get.Body.Span)} messageId={get.BasicProperties.MessageId} headers={Format(get.BasicProperties.Headers)}";
        }

        output.WriteLine($"RabbitMQ {await Version(rabbit)}, {failure}, dead-letter {deadLetter}:");
        output.WriteLine($"  deliveries: {deliveries.Count}{(stoppedAtCap ? $" (test stopped at cap {Cap})" : "")} in {elapsed:0.0} s");
        output.WriteLine($"  delivery times: first at {times[0]:0.000} s, last at {times[^1]:0.000} s, first to last {times[^1] - times[0]:0.000} s (the total above includes the test's waits)");
        output.WriteLine($"  redelivered flags: {deliveries.Count(d => d.Redelivered)} of {deliveries.Count}");
        output.WriteLine($"  first and last: {Summarise(deliveries)}");
        output.WriteLine($"  queues after (rabbitmqctl): {Show(state)}");
        output.WriteLine($"  ready per passive declare: {passive}");
        output.WriteLine($"  dead-lettered message: {dlqMessage}");
        var queueArgs = (await Ctl(rabbit, "list_queues", "name", "arguments")).Split("; ").FirstOrDefault(l => l.StartsWith(queue + " ")) ?? "";
        output.WriteLine($"  queue arguments: {queueArgs}");

        // What was measured (RabbitMQ 4.1.x and 4.4.x images, see the blog post for the runs):
        if (version == "4.4" && failure == Failure.NackRequeue)
        {
            // From 4.3, basic.nack with requeue=true does not count: no limit, no x-delivery-count, nothing dead-lettered.
            Assert.True(stoppedAtCap);
            Assert.Equal(Cap, deliveries.Count);
            Assert.All(deliveries, d => Assert.Equal("none", d.DeliveryCount));
            Assert.Equal(1u, queueReady);
            Assert.Equal(0u, dlqReady);
            return;
        }
        // Everything else: delivery 1 plus 20 redeliveries (x-delivery-count 1..20), then the message leaves the queue.
        Assert.False(stoppedAtCap);
        Assert.Equal(21, deliveries.Count);
        Assert.Equal(20, deliveries.Count(d => d.Redelivered));
        Assert.Equal("none", deliveries[0].DeliveryCount);
        for (var i = 1; i < deliveries.Count; i++) Assert.Equal(i.ToString(), deliveries[i].DeliveryCount);
        Assert.Equal(0u, queueReady);
        if (deadLetter == DeadLetter.None) return;  // gone: dropped, nowhere to look for it
        Assert.Equal(1u, dlqReady);
        Assert.Contains($"x-death=[{{count=1, exchange=, queue={queue}, reason=delivery_limit", dlqMessage);
        Assert.Contains("x-first-death-reason=delivery_limit", dlqMessage);
        Assert.DoesNotContain("x-delivery-count", dlqMessage);
    }

    // ---------- MassTransit ----------

    public record ThrowWork(string Name);
    public record CrashWork(string Name);

    static readonly ConcurrentQueue<string> MtDeliveries = new();
    static readonly ConcurrentQueue<double> MtTimes = new();  // seconds since the publish at each handler call
    static readonly Stopwatch MtClock = new();
    static readonly SemaphoreSlim CrashStarted = new(0);
    static readonly SemaphoreSlim CrashRelease = new(0);

    static string MtDelivery(ReceiveContext r) =>
        $"redelivered={r.Redelivered} x-delivery-count={(r.TransportHeaders.TryGetHeader("x-delivery-count", out var c) ? Format(c) : "none")}";

    public sealed class ThrowingConsumer : IConsumer<ThrowWork>
    {
        public Task Consume(ConsumeContext<ThrowWork> context)
        {
            MtTimes.Enqueue(MtClock.Elapsed.TotalSeconds);
            MtDeliveries.Enqueue(MtDelivery(context.ReceiveContext));
            throw new InvalidOperationException("handler failed");
        }
    }

    public sealed class CrashingConsumer : IConsumer<CrashWork>
    {
        public async Task Consume(ConsumeContext<CrashWork> context)
        {
            MtTimes.Enqueue(MtClock.Elapsed.TotalSeconds);
            MtDeliveries.Enqueue(MtDelivery(context.ReceiveContext));
            CrashStarted.Release();
            await CrashRelease.WaitAsync();  // the test closes the connection while we are "working"
        }
    }

    static readonly ConcurrentQueue<string> MtLogs = new();

    // Warnings and errors MassTransit logs, first line only, ids and ports masked so repeats collapse.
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
                var m = System.Text.RegularExpressions.Regex.Replace(formatter(state, exception), "[0-9a-f]{8}-[0-9a-f-]{27}|[0-9a-z]{26,}|:[0-9]{4,5}|amq[.]ctag-[^ ,]+", "*");
                MtLogs.Enqueue($"{logLevel} {Short(m)}{(exception is null ? "" : $" ({exception.GetType().Name})")}".Replace("->", "to"));
            }
        }
    }

    public enum MtFailure { HandlerThrows, ConnectionClosedMidMessage }

    [Theory]
    [InlineData("4.1", MtFailure.HandlerThrows)]
    [InlineData("4.1", MtFailure.ConnectionClosedMidMessage)]
    public async Task MassTransit_quorum_endpoint(string version, MtFailure failure)
    {
        var rabbit = brokers.For(version);
        MtDeliveries.Clear();
        MtTimes.Clear();
        while (CrashStarted.CurrentCount > 0) CrashStarted.Wait();
        while (CrashRelease.CurrentCount > 0) CrashRelease.Wait();
        var queue = failure == MtFailure.HandlerThrows ? "mt-throws" : "mt-crash";

        MtLogs.Clear();
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(new LogCollector()));
        services.AddMassTransit(x =>
        {
            x.AddConsumer<ThrowingConsumer>();
            x.AddConsumer<CrashingConsumer>();
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(rabbit.GetConnectionString()));
                cfg.ReceiveEndpoint(queue, e =>
                {
                    e.SetQuorumQueue();
                    if (failure == MtFailure.HandlerThrows) e.ConfigureConsumer<ThrowingConsumer>(context);
                    else e.ConfigureConsumer<CrashingConsumer>(context);
                });
            });
        });
        await using var provider = services.BuildServiceProvider();
        var busControl = provider.GetRequiredService<IBusControl>();
        await busControl.StartAsync();
        var clock = Stopwatch.StartNew();
        MtClock.Restart();
        var closes = 0;
        var lastCloseAt = 0.0;

        if (failure == MtFailure.HandlerThrows)
        {
            await busControl.Publish(new ThrowWork("poison"));
            await Task.Delay(5000);
        }
        else
        {
            await busControl.Publish(new CrashWork("poison"));
            while (clock.Elapsed < TimeSpan.FromSeconds(150) && await CrashStarted.WaitAsync(TimeSpan.FromSeconds(15)))
            {
                var r = await rabbit.ExecAsync(["rabbitmqctl", "close_all_connections", "simulated consumer crash"]);
                Assert.Equal(0, r.ExitCode);
                closes++;
                lastCloseAt = clock.Elapsed.TotalSeconds;
                CrashRelease.Release();  // the handler returns; its ack goes to a closed channel
            }
        }
        var elapsed = clock.Elapsed.TotalSeconds;
        await using var raw = await new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) }.CreateConnectionAsync();
        var (state, passive) = await Settled(rabbit, raw, queue, queue + "_error");
        var queueArgs = (await Ctl(rabbit, "list_queues", "name", "arguments")).Split("; ").Where(l => l.StartsWith(queue)).ToArray();
        await busControl.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);

        var d = MtDeliveries.ToArray();
        output.WriteLine($"MassTransit on RabbitMQ {await Version(rabbit)}, {failure}:");
        output.WriteLine($"  handler calls: {d.Length} in {elapsed:0.0} s, connections closed by the test: {closes}");
        var mt = MtTimes.ToArray();
        output.WriteLine($"  handler call times since the publish: first at {mt[0]:0.0} s, last at {mt[^1]:0.0} s{(closes > 0 ? $", last connection close done at {lastCloseAt:0.0} s" : "")} (the total above includes the test's last wait)");
        output.WriteLine($"  first and last: {string.Join(", ", d.Select((x, i) => (x, i)).Where(t => t.i < 3 || t.i >= d.Length - 3).Select(t => $"#{t.i + 1} {t.x}"))}");
        output.WriteLine($"  queues after (rabbitmqctl): {Show(state)}");
        output.WriteLine($"  ready per passive declare: {passive}");
        output.WriteLine($"  queue arguments: {string.Join(" | ", queueArgs)}");
        output.WriteLine($"  MassTransit warnings/errors: {MtLogs.Count}{(MtLogs.IsEmpty ? "" : ", distinct: " + string.Join(" | ", MtLogs.Distinct().Take(5)))}");

        var mainReady = await PassiveReady(raw, queue);
        var errorReady = await PassiveReady(raw, queue + "_error");
        Assert.Equal(0u, mainReady);
        if (failure == MtFailure.HandlerThrows)
        {
            // One delivery, then MassTransit itself moves the message to mt-throws_error; the delivery limit never comes into play.
            Assert.Single(d);
            Assert.Equal(1u, errorReady);
        }
        else
        {
            // 21 deliveries (x-delivery-count up to 20), then the broker drops it: no _error queue, nothing anywhere.
            Assert.Equal(21, d.Length);
            Assert.Equal(21, closes);
            Assert.EndsWith("x-delivery-count=20", d[^1]);
            Assert.Null(errorReady);
            Assert.Equal(21, MtLogs.Count(l => l.Contains("Consumer Channel Shutdown")));
        }
    }
}
