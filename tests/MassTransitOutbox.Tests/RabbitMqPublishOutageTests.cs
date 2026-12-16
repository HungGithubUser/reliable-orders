using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// What does IBus.Publish do, with MassTransit 8.5 on a real RabbitMQ 4.1, when the broker goes away mid-flight?
// Two outages: the broker closes every client connection (as on a broker restart or a node failover), and the broker
// process is frozen with docker pause (as in a network partition: the TCP connection stays open, nothing answers).
// For each: a Publish without a token and a Publish with a 5-second token, how long each takes, what it returns or
// throws, and whether the messages arrive once the broker is back.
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

    public enum Outage { BrokerClosesConnections, BrokerFrozen }

    static readonly TimeSpan Watch = TimeSpan.FromSeconds(150);

    // Starts a publish and reports how it ended within the watch window: completed, threw (type), or still pending.
    static async Task<(string Outcome, double Seconds, Task Task)> Observe(Func<Task> publish)
    {
        var clock = Stopwatch.StartNew();
        var task = Task.Run(publish);
        var done = await Task.WhenAny(task, Task.Delay(Watch));
        var seconds = clock.Elapsed.TotalSeconds;
        if (done != task) return ($"still pending after {Watch.TotalSeconds:0} s", seconds, task);
        if (task.IsCompletedSuccessfully) return ("completed", seconds, task);
        if (task.IsCanceled) return ("cancelled (TaskCanceledException)", seconds, task);
        var ex = task.Exception!.GetBaseException();
        return ($"threw {ex.GetType().Name}: {ex.Message.Split('\n')[0]}", seconds, task);
    }

    [Theory]
    [InlineData(Outage.BrokerClosesConnections)]
    [InlineData(Outage.BrokerFrozen)]
    public async Task Publishing_while_the_broker_is_away(Outage outage)
    {
        PingRecorder.Received.Clear(); PingRecorder.Log.Clear();
        var services = new ServiceCollection();
        services.AddMassTransit(x =>
        {
            x.AddConsumer<PingRecorder>();
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()));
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
        // Take the broker away.
        PingRecorder.Clock = Stopwatch.StartNew();
        if (outage == Outage.BrokerClosesConnections)
        {
            var r = await _rabbit.ExecAsync(["rabbitmqctl", "close_all_connections", "test outage"]);
            Assert.Equal(0, r.ExitCode);
            events.Enqueue($"first close done@{PingRecorder.Clock.Elapsed.TotalSeconds:0.0}s");
            // Keep closing new connections for a while, so the outage lasts longer than one reconnect attempt.
            _ = Task.Run(async () =>
            {
                for (var i = 0; i < 20; i++) { await Task.Delay(500); await _rabbit.ExecAsync(["rabbitmqctl", "close_all_connections", "test outage"]); }
                events.Enqueue($"closing stopped@{PingRecorder.Clock.Elapsed.TotalSeconds:0.0}s");
            });
        }
        else
        {
            await _rabbit.PauseAsync();
        }

        events.Enqueue($"publishes start@{PingRecorder.Clock.Elapsed.TotalSeconds:0.0}s");
        var noToken = await Observe(() => bus.Publish(new Ping("no-token")));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var withToken = await Observe(() => bus.Publish(new Ping("5s-token"), cts.Token));

        // Bring it back and see what arrives.
        if (outage == Outage.BrokerFrozen) await _rabbit.UnpauseAsync();
        events.Enqueue($"recovery starts@{PingRecorder.Clock.Elapsed.TotalSeconds:0.0}s");
        var recovery = Stopwatch.StartNew();
        await Task.WhenAny(noToken.Task, Task.Delay(TimeSpan.FromSeconds(60)));
        var noTokenDoneAfter = recovery.Elapsed.TotalSeconds;
        var noTokenAfter = noToken.Task.IsCompletedSuccessfully ? "completed" : noToken.Task.IsFaulted ? "faulted" : "still pending";
        var afterRecovery = await Observe(() => bus.Publish(new Ping("after")));
        for (var i = 0; i < 100 && !PingRecorder.Received.Contains("after"); i++) await Task.Delay(100);
        await Task.Delay(1000);

        var received = PingRecorder.Received.ToArray();
        output.WriteLine($"{outage}:");
        output.WriteLine($"  publish, no token:   {noToken.Outcome} ({noToken.Seconds:0.0} s); once the broker was back: {noTokenAfter} (within {noTokenDoneAfter:0.0} s of recovery starting)");
        output.WriteLine($"  publish, 5 s token:  {withToken.Outcome} ({withToken.Seconds:0.0} s)");
        output.WriteLine($"  publish, afterwards: {afterRecovery.Outcome} ({afterRecovery.Seconds:0.0} s)");
        output.WriteLine($"  consumer received:   [{string.Join(", ", PingRecorder.Log)}]");
        output.WriteLine($"  timeline:            {string.Join("; ", events)}");

        await busControl.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
        Assert.Contains("after", received);
        if (outage == Outage.BrokerFrozen)
        {
            Assert.StartsWith("still pending", noToken.Outcome);      // no exception, no timeout: it waits for the broker
            Assert.StartsWith("cancelled", withToken.Outcome);
            Assert.Contains("5s-token", received);                  // the cancelled publish was delivered anyway
            Assert.Contains("no-token", received);
        }
        else
        {
            Assert.Equal(new[] { "5s-token", "after", "before", "no-token" }, received.Order().ToArray());
        }
    }
}
