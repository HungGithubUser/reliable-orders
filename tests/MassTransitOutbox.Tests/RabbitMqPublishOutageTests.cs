using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// What does IBus.Publish do, with MassTransit 8.5 on a real RabbitMQ 4.1, when the broker goes away mid-flight?
// Three outages: the RabbitMQ application is stopped for 10 s and started again (connections closed, the port refuses),
// and the broker process is frozen with docker pause (a network partition: TCP stays open, nothing answers), with the
// default heartbeat and with a 10 s heartbeat. Two publishes start together during the outage, one without a token and one
// with a 5-second token; the test records how each ends and what the consumer receives once the broker is back.
public sealed class RabbitMqPublishOutageTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();

    public Task InitializeAsync() => _rabbit.StartAsync();
    public Task DisposeAsync() => _rabbit.DisposeAsync().AsTask();

    public record Ping(string Name);

    public sealed class PingRecorder : IConsumer<Ping>
    {
        public static readonly ConcurrentQueue<string> Received = new();
        public static readonly ConcurrentQueue<string> Log = new();
        public static Stopwatch Clock = Stopwatch.StartNew();
        public Task Consume(ConsumeContext<Ping> context)
        {
            Received.Enqueue(context.Message.Name);
            Log.Enqueue($"{context.Message.Name}@{Clock.Elapsed.TotalSeconds:0.0}s{(context.ReceiveContext.Redelivered ? " (redelivered)" : "")}");
            return Task.CompletedTask;
        }
    }

    public enum Outage { BrokerAppStoppedFor10s, BrokerFrozen, BrokerFrozenWith10sHeartbeat }

    // The default-heartbeat frozen case watches for 150 s; OUTAGE_WATCH_SECONDS overrides it for longer local runs.
    static TimeSpan WatchFor(Outage outage) => outage switch
    {
        Outage.BrokerFrozen => TimeSpan.FromSeconds(int.TryParse(Environment.GetEnvironmentVariable("OUTAGE_WATCH_SECONDS"), out var s) ? s : 150),
        _ => TimeSpan.FromSeconds(60),
    };

    // Waits for a publish within the window and reports how it ended: completed, cancelled or threw (actual type), or pending.
    static async Task<(string Outcome, double Seconds)> Observe(Task task, Stopwatch clock, TimeSpan window)
    {
        var remaining = window - clock.Elapsed;
        var done = await Task.WhenAny(task, Task.Delay(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero));
        var seconds = clock.Elapsed.TotalSeconds;
        if (done != task) return ($"still pending after {window.TotalSeconds:0} s", seconds);
        try { await task; return ("completed", seconds); }
        catch (OperationCanceledException e) { return ($"cancelled ({e.GetType().Name})", seconds); }
        catch (Exception e) { return ($"threw {e.GetType().Name}: {e.Message.Split('\n')[0]}", seconds); }
    }

    [Theory]
    [InlineData(Outage.BrokerAppStoppedFor10s)]
    [InlineData(Outage.BrokerFrozen)]
    [InlineData(Outage.BrokerFrozenWith10sHeartbeat)]
    public async Task Publishing_while_the_broker_is_away(Outage outage)
    {
        PingRecorder.Received.Clear(); PingRecorder.Log.Clear();
        var services = new ServiceCollection();
        services.AddMassTransit(x =>
        {
            x.AddConsumer<PingRecorder>();
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()), h =>
                {
                    if (outage == Outage.BrokerFrozenWith10sHeartbeat) h.Heartbeat(10);
                });
                cfg.ConfigureEndpoints(context);
            });
        });
        await using var provider = services.BuildServiceProvider();
        var busControl = provider.GetRequiredService<IBusControl>();
        await busControl.StartAsync();
        var bus = provider.GetRequiredService<IBus>();

        await bus.Publish(new Ping("before"));
        for (var i = 0; i < 50 && PingRecorder.Received.Count < 1; i++) await Task.Delay(100);
        Assert.Equal(1, PingRecorder.Received.Count);

        var events = new ConcurrentQueue<string>();
        PingRecorder.Clock = Stopwatch.StartNew();
        string T() => $"{PingRecorder.Clock.Elapsed.TotalSeconds:0.0}s";
        Task restart = Task.CompletedTask;
        if (outage == Outage.BrokerAppStoppedFor10s)
        {
            // The RabbitMQ application stops (connections closed, AMQP port refuses) and starts again 10 s later.
            var r = await _rabbit.ExecAsync(["rabbitmqctl", "stop_app"]);
            Assert.Equal(0, r.ExitCode);
            events.Enqueue($"broker app stopped@{T()}");
            restart = Task.Run(async () =>
            {
                await Task.Delay(TimeSpan.FromSeconds(10));
                var s = await _rabbit.ExecAsync(["rabbitmqctl", "start_app"]);
                events.Enqueue($"broker app started (exit {s.ExitCode})@{T()}");
            });
        }
        else
        {
            await _rabbit.PauseAsync();
            events.Enqueue($"broker frozen@{T()}");
        }

        // Both publishes start at the same moment, during the outage.
        var window = WatchFor(outage);
        var clock = Stopwatch.StartNew();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var noTokenTask = Task.Run(() => bus.Publish(new Ping("no-token")));
        var withTokenTask = Task.Run(() => bus.Publish(new Ping("5s-token"), cts.Token));
        var withToken = await Observe(withTokenTask, clock, window);
        var noToken = await Observe(noTokenTask, clock, window);

        // Bring it back (if it is not back already) and see what arrives.
        if (outage != Outage.BrokerAppStoppedFor10s) { await _rabbit.UnpauseAsync(); events.Enqueue($"broker unfrozen@{T()}"); }
        await restart;
        var recovery = Stopwatch.StartNew();
        await Task.WhenAny(noTokenTask, Task.Delay(TimeSpan.FromSeconds(60)));
        var noTokenAfter = noTokenTask.IsCompletedSuccessfully ? "completed" : noTokenTask.IsFaulted || noTokenTask.IsCanceled ? "had failed" : "still pending";
        var noTokenDoneAfter = recovery.Elapsed.TotalSeconds;
        var afterClock = Stopwatch.StartNew();
        var afterRecovery = await Observe(Task.Run(() => bus.Publish(new Ping("after"))), afterClock, TimeSpan.FromSeconds(60));
        for (var i = 0; i < 300 && !PingRecorder.Received.Contains("after"); i++) await Task.Delay(100);
        await Task.Delay(2000);

        var received = PingRecorder.Received.ToArray();
        output.WriteLine($"{outage}:");
        output.WriteLine($"  publish, 5 s token:  {withToken.Outcome} ({withToken.Seconds:0.0} s)");
        output.WriteLine($"  publish, no token:   {noToken.Outcome} ({noToken.Seconds:0.0} s); after recovery: {noTokenAfter} (checked within {noTokenDoneAfter:0.0} s)");
        output.WriteLine($"  publish, afterwards: {afterRecovery.Outcome} ({afterRecovery.Seconds:0.0} s)");
        output.WriteLine($"  consumer received:   [{string.Join(", ", PingRecorder.Log)}]");
        output.WriteLine($"  timeline:            {string.Join("; ", events)}");

        await busControl.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
        Assert.Contains("after", received);
        if (outage == Outage.BrokerFrozen)
        {
            Assert.StartsWith("still pending", noToken.Outcome);      // no exception within the window
            Assert.StartsWith("cancelled", withToken.Outcome);
            Assert.Contains("5s-token", received);                  // the cancelled publish was delivered anyway
        }
        else if (outage == Outage.BrokerFrozenWith10sHeartbeat)
        {
            Assert.StartsWith("still pending", noToken.Outcome);      // a 10 s heartbeat did not make it fail within 60 s
            Assert.StartsWith("cancelled", withToken.Outcome);
            Assert.Contains("no-token", received);                  // delivered (twice in every local run; not asserted)
        }
        else
        {
            Assert.StartsWith("completed", noToken.Outcome);          // it waited for the restart, then went through
            Assert.True(noToken.Seconds > 9, "the publish should have waited for the broker to restart");
            Assert.StartsWith("cancelled", withToken.Outcome);
            Assert.Equal(1, received.Count(r => r == "no-token"));
        }
    }
}
