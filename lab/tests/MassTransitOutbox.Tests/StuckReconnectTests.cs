using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using RabbitMqConfirms.Tests;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// The connection drops, and the first reconnect is accepted, stays open and is never answered. Does the bus consume again by itself?
//  - MassTransit 8.5.13 (RabbitMQ.Client 7.3.0): yes.
//  - 8.5.12 (RabbitMQ.Client 7.2.2): not in the 75 seconds of this test. The bus stays Degraded.
//    ASP.NET Core answers 200 for Degraded by default, so alert on the status itself when it lasts for minutes.
// Run both:
//   dotnet test tests/MassTransitOutbox.Tests --filter StuckReconnect
//   dotnet test tests/MassTransitOutbox.Tests --filter StuckReconnect -p:MassTransitVersion=8.5.12
// The same test without MassTransit is in RabbitMqConfirms.Tests.
public sealed class StuckReconnectTests(ITestOutputHelper output) : IAsyncLifetime
{
    static readonly TimeSpan Window = TimeSpan.FromSeconds(75);  // the version with the fix needs about 30 s

    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    readonly ConcurrentQueue<string> _handled = new();
    ReconnectProxy _proxy = null!;
    IBusControl _bus = null!;     // the bus under test, connected through the proxy
    IBusControl _sender = null!;  // connected straight to the broker

    public record PlaceOrder(string Id);

    public async Task InitializeAsync()
    {
        await _rabbit.StartAsync();
        var port = _rabbit.GetMappedPublicPort(5672);
        _proxy = new ReconnectProxy(_rabbit.Hostname, port);
        await StartServiceAsync();
        _sender = CreateBus(_rabbit.Hostname, port);
        await _sender.StartAsync(Limit());
        await SendAsync("before");
        Assert.True(await HandledWithinAsync("before", TimeSpan.FromSeconds(30)));
        Assert.Equal(BusHealthStatus.Healthy, _bus.CheckHealth().Status);
    }

    public async Task DisposeAsync()
    {
        await _bus.StopAsync(Limit());
        await _sender.StopAsync(Limit());
        _proxy.Dispose();
        await _rabbit.DisposeAsync();
    }

    [Fact]
    public async Task First_reconnect_is_never_answered()
    {
        _proxy.CutAndLeaveNextUnanswered();
        await SendAsync("after");

        var cameBack = await HandledWithinAsync("after", Window);
        var health = _bus.CheckHealth().Status;
        output.WriteLine($"{Versions}: came back {cameBack}, health {health}, connections {_proxy.Accepted}, unanswered {_proxy.Unanswered}");

        Assert.Equal(1, _proxy.Unanswered);
        Assert.Equal(RabbitMqClientVersion.GivesUpOnUnansweredConnection, cameBack);
        if (cameBack)
        {
            Assert.Equal(BusHealthStatus.Healthy, await _bus.WaitForHealthStatus(BusHealthStatus.Healthy, TimeSpan.FromSeconds(30)));
            return;
        }

        Assert.Equal(BusHealthStatus.Degraded, health);
        Assert.Equal(2, _proxy.Accepted);  // the first connection and the unanswered one: there was no further attempt

        // What helps without an upgrade: restart the service. Here that is a new bus instance.
        await _bus.StopAsync(Limit());
        await StartServiceAsync();
        Assert.True(await HandledWithinAsync("after", TimeSpan.FromSeconds(30)));
        Assert.Equal(BusHealthStatus.Healthy, await _bus.WaitForHealthStatus(BusHealthStatus.Healthy, TimeSpan.FromSeconds(30)));
    }

    // Control: an ordinary broker restart. Both versions come back by themselves.
    [Fact]
    public async Task Broker_restarts()
    {
        Assert.Equal(0, (await _rabbit.ExecAsync(["rabbitmqctl", "stop_app"])).ExitCode);
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.Equal(0, (await _rabbit.ExecAsync(["rabbitmqctl", "start_app"])).ExitCode);
        Assert.Equal(BusHealthStatus.Healthy, await _sender.WaitForHealthStatus(BusHealthStatus.Healthy, Window));
        await SendAsync("after");

        var cameBack = await HandledWithinAsync("after", Window);
        output.WriteLine($"{Versions}: came back {cameBack}, health {_bus.CheckHealth().Status}, connections {_proxy.Accepted}");

        Assert.True(cameBack);
        Assert.Equal(BusHealthStatus.Healthy, await _bus.WaitForHealthStatus(BusHealthStatus.Healthy, TimeSpan.FromSeconds(30)));
        Assert.Equal(0, _proxy.Unanswered);
        Assert.True(_proxy.Accepted > 1);  // it did have to reconnect
    }

    async Task StartServiceAsync()
    {
        _bus = CreateBus("127.0.0.1", _proxy.Port, cfg => cfg.ReceiveEndpoint("orders", endpoint =>
            endpoint.Handler<PlaceOrder>(context => { _handled.Enqueue(context.Message.Id); return Task.CompletedTask; })));
        await _bus.StartAsync(Limit());
    }

    static string Versions => $"MassTransit {typeof(IBus).Assembly.GetName().Version}, RabbitMQ.Client {RabbitMqClientVersion.Current}";

    static CancellationToken Limit() => new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token;

    static IBusControl CreateBus(string host, int port, Action<IRabbitMqBusFactoryConfigurator>? configure = null) =>
        Bus.Factory.CreateUsingRabbitMq(cfg =>
        {
            cfg.Host(host, (ushort)port, "/", h =>
            {
                h.Username(RabbitMqBuilder.DefaultUsername);
                h.Password(RabbitMqBuilder.DefaultPassword);
            });
            configure?.Invoke(cfg);
        });

    async Task SendAsync(string id)
    {
        var orders = await _sender.GetSendEndpoint(new Uri("queue:orders"));
        await orders.Send(new PlaceOrder(id), Limit());
    }

    async Task<bool> HandledWithinAsync(string id, TimeSpan limit)
    {
        for (var waited = Stopwatch.StartNew(); waited.Elapsed < limit; await Task.Delay(250))
            if (_handled.Contains(id)) return true;
        return false;
    }
}
