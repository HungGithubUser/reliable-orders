using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Configurations;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace Wolverine.Tests;

// Can Wolverine's durable outbox lose messages? The broker freezes (docker pause: connections stay open, nothing is read),
// 50 orders are placed through the EF Core outbox, and then the broker is killed (SIGKILL, while still frozen) and
// started again. Same container, so it keeps its disk and its port.
//  - Without publisher confirms (Wolverine's default) a publish returns once the client has queued the bytes to send, and
//    the outbox row is deleted. Those bytes are lost with the connection.
//  - With publisher confirms a publish returns once the broker has answered, so the rows stay until then.
// The control: one order is placed before the freeze, and its message waits in the queue. It must survive the kill in both
// cases. That shows that the queue and the messages are durable, so that a loss is not caused by the restart itself.
public sealed class WolverineOutboxPublisherConfirmsTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int N = 50;
    static readonly int RabbitPort = FreePort();  // fixed: a random host port would change when the container restarts

    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").WithPortBinding(RabbitPort, 5672).Build();

    public Task InitializeAsync() => Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
    public async Task DisposeAsync() { await _postgres.DisposeAsync(); await _rabbit.DisposeAsync(); }

    static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    // docker kill. StopAsync would send SIGTERM first and wake the broker up, so it could still read its sockets.
    async Task KillBrokerAsync()
    {
        using var docker = TestcontainersSettings.OS.DockerEndpointAuthConfig!.GetDockerClientBuilder().Build();
        await docker.Containers.KillContainerAsync(_rabbit.Id, new ContainerKillParameters { Signal = "SIGKILL" });
        for (var i = 0; i < 100; i++)
        {
            if (!(await docker.Containers.InspectContainerAsync(_rabbit.Id)).State.Running) return;
            await Task.Delay(100);
        }
        Assert.Fail("the broker container is still running 10 s after the kill");
    }

    static async Task<bool> WaitUntilAsync(Func<Task<bool>> condition, int seconds)
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed < TimeSpan.FromSeconds(seconds))
        {
            if (await condition()) return true;
            await Task.Delay(250);
        }
        return false;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Broker_freezes_while_orders_are_placed_and_is_then_killed(bool publisherConfirms)
    {
        var pg = _postgres.GetConnectionString();
        var amqp = _rabbit.GetConnectionString();
        var clock = Stopwatch.StartNew();
        var logs = new LogCollector(clock);
        await Shop.CreateOrdersTableAsync(pg);
        using var host = Shop.BuildHost(pg, amqp, SendMode.DurableOutbox, logs, publisherConfirms);
        await host.StartAsync();

        // The control: this message is in the queue before the freeze.
        var control = Guid.NewGuid();
        await Shop.PlaceOrderAsync(host.Services, SendMode.DurableOutbox, control);
        Assert.True(await WaitUntilAsync(async () =>
            await Shop.QueueDepthAsync(amqp) == 1 && await Shop.OutgoingAsync(pg) == 0, 30), "the control message did not arrive");
        await Task.Delay(TimeSpan.FromSeconds(2));  // let the broker write it to disk

        clock.Restart();
        logs.Warnings.Clear(); logs.Interesting.Clear(); logs.Errors = 0;
        await _rabbit.PauseAsync();
        var placed = new List<Guid>();
        var waits = new List<double>();  // seconds per PlaceOrderAsync call
        for (var i = 0; i < N; i++)
        {
            var id = Guid.NewGuid();
            var call = Stopwatch.StartNew();
            await Shop.PlaceOrderAsync(host.Services, SendMode.DurableOutbox, id);  // does not throw, but with confirms it can wait minutes for the broker
            waits.Add(call.Elapsed.TotalSeconds);
            placed.Add(id);
        }
        var placedAt = clock.Elapsed.TotalSeconds;
        await Task.Delay(TimeSpan.FromSeconds(5));  // time for the outbox to send, and to delete what it takes for sent
        var ordersCommitted = await Shop.OrdersAsync(pg) - 1;  // without the control
        var outboxWhileFrozen = await Shop.OutgoingAsync(pg);

        await KillBrokerAsync();
        var killedAt = clock.Elapsed.TotalSeconds;
        await _rabbit.StartAsync();
        Assert.True(await WaitUntilAsync(async () => await Shop.QueueDepthAsync(amqp) >= 0, 60), "the broker did not come back");
        var backAt = clock.Elapsed.TotalSeconds;

        // Everything arrived, or 30 s passed: several rounds of the durability agent, which looks for rows every 5 s.
        await WaitUntilAsync(async () => await Shop.QueueDepthAsync(amqp) >= N + 1 && await Shop.OutgoingAsync(pg) == 0, 30);
        var settledAt = clock.Elapsed.TotalSeconds;
        var counts = await Shop.DrainAsync(amqp);
        var outboxAtEnd = await Shop.OutgoingAsync(pg);
        await host.StopAsync();

        var arrived = placed.Count(counts.ContainsKey);
        var controlArrived = counts.ContainsKey(control);
        output.WriteLine($"Publisher confirms {(publisherConfirms ? "on" : "off")}: {N} orders placed while the broker was frozen, then the broker was killed and restarted");
        output.WriteLine($"  orders committed: {ordersCommitted}; outbox rows 5 s later, still frozen: {outboxWhileFrozen}");
        output.WriteLine($"  after the restart: {arrived} of {N} arrived, {N - arrived} lost, {counts.Values.Sum() - counts.Count} duplicates; outbox rows at end: {outboxAtEnd}");
        output.WriteLine($"  control message from before the freeze: {(controlArrived ? "survived" : "LOST")}");
        output.WriteLine($"  clock: placed {placedAt:0.0} s, killed {killedAt:0.0} s, broker back {backAt:0.0} s, counted {settledAt:0.0} s");
        output.WriteLine($"  placing one order took: first {waits[0]:0.0} s, slowest {waits.Max():0.0} s, over 1 s: {waits.Count(w => w > 1)} of {N} (order {string.Join(", ", waits.Select((w, i) => (w, i)).Where(x => x.w > 1).Take(10).Select(x => $"{x.i + 1}: {x.w:0.0} s"))})");
        output.WriteLine($"  errors logged: {logs.Errors}; warnings/errors first: {string.Join(" | ", logs.Warnings.Take(3))}");

        Assert.Equal(N, ordersCommitted);
        Assert.True(controlArrived, "the control message was lost: the queue or the message is not durable");
        Assert.Equal(0, outboxAtEnd);
        if (publisherConfirms)
        {
            Assert.Equal(N, outboxWhileFrozen);  // no publish succeeded, so every row stayed
            Assert.Equal(N, arrived);
        }
        else
        {
            Assert.Equal(0, outboxWhileFrozen);  // "sent": every row is already deleted
            Assert.Equal(0, arrived);
        }
    }
}
