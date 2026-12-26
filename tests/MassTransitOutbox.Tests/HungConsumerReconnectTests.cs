using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using RabbitMqConfirms.Tests;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// One bus, two endpoints. "reports" has a handler that hangs, "orders" is quick. The broker then closes the connections.
// Does "orders" consume again while the handler in "reports" is still hanging?
// First reported by a user: https://github.com/MassTransit/MassTransit/discussions/6253
//  - The handler observes its token, or has a bus of its own: "orders" was back after about a second, in every run on both versions.
//  - It ignores the token on the same bus, watched for 120 s, connections closed / broker restarted:
//      8.5.12 (RabbitMQ.Client 7.2.2):          not back in 4 of 25 / 6 of 25. In 9 of these 10, also not after the handler had ended.
//      8.5.13 (RabbitMQ.Client 7.3.0 or 7.3.1): not back in 6 of 10 / 2 of 10. Always back once the handler had ended.
//  - The bus reported Healthy every time, so alert on a queue with 0 consumers.
// Those runs used HUNG_WINDOW=120 (seconds) and HUNG_RUNS=5 or 10. To run both versions:
//   dotnet test tests/MassTransitOutbox.Tests --filter HungConsumerReconnect
//   dotnet test tests/MassTransitOutbox.Tests --filter HungConsumerReconnect -p:MassTransitVersion=8.5.12
public sealed class HungConsumerReconnectTests(ITestOutputHelper output) : IAsyncLifetime
{
    static readonly TimeSpan Window = TimeSpan.FromSeconds(double.Parse(Environment.GetEnvironmentVariable("HUNG_WINDOW") ?? "45"));

    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    readonly ConcurrentQueue<string> _handled = new();
    readonly TaskCompletionSource _hang = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly List<IBusControl> _buses = [];
    IBusControl _sender = null!;
    int _reportsStarted;

    public record PlaceOrder(string Id);
    public record MakeReport(string Id);

    public enum Handler { None, IgnoresToken, ObservesToken, StopsWaitingAfter20Seconds, IgnoresTokenOnItsOwnBus }
    public enum Fault { ConnectionsClosed, BrokerRestart }

    public static IEnumerable<object[]> Runs() =>
        Enumerable.Range(1, int.Parse(Environment.GetEnvironmentVariable("HUNG_RUNS") ?? "1")).Select(run => new object[] { run });

    public Task InitializeAsync() => _rabbit.StartAsync();

    public async Task DisposeAsync()
    {
        _hang.TrySetResult();
        foreach (var bus in _buses)
            try { await bus.StopAsync(Limit()); } catch (Exception e) { output.WriteLine($"stop: {e.GetType().Name}"); }
        await _rabbit.DisposeAsync();
    }

    [Theory, MemberData(nameof(Runs))]
    public Task A_closed_hung_handler_ignores_token(int run) => RunAsync("a", run, Handler.IgnoresToken, Fault.ConnectionsClosed);

    [Theory, MemberData(nameof(Runs))]
    public Task B_closed_handler_observes_token(int run) => RunAsync("b", run, Handler.ObservesToken, Fault.ConnectionsClosed);

    [Theory, MemberData(nameof(Runs))]
    public Task C_closed_no_hung_handler(int run) => RunAsync("c", run, Handler.None, Fault.ConnectionsClosed);

    [Theory, MemberData(nameof(Runs))]
    public Task D_restart_hung_handler_ignores_token(int run) => RunAsync("d", run, Handler.IgnoresToken, Fault.BrokerRestart);

    [Theory, MemberData(nameof(Runs))]
    public Task E_closed_handler_stops_waiting_after_20_seconds(int run) => RunAsync("e-limit", run, Handler.StopsWaitingAfter20Seconds, Fault.ConnectionsClosed);

    [Theory, MemberData(nameof(Runs))]
    public Task F_closed_hung_handler_on_its_own_bus(int run) => RunAsync("f-own-bus", run, Handler.IgnoresTokenOnItsOwnBus, Fault.ConnectionsClosed);

    async Task RunAsync(string name, int run, Handler handler, Fault fault)
    {
        var service = await StartAsync(cfg =>
        {
            Orders(cfg);
            if (handler != Handler.IgnoresTokenOnItsOwnBus) Reports(cfg, handler);
        });
        if (handler == Handler.IgnoresTokenOnItsOwnBus) await StartAsync(cfg => Reports(cfg, handler));
        _sender = await StartAsync(_ => { });

        await SendAsync("orders", new PlaceOrder("before"));
        await SendAsync("reports", new MakeReport("report"));
        Assert.True(await WithinAsync(() => _handled.Contains("before") && _reportsStarted == 1, TimeSpan.FromSeconds(30)));
        Assert.Equal(BusHealthStatus.Healthy, service.CheckHealth().Status);
        await Task.Delay(1000);  // let the acks arrive

        var old = await ConnectionsAsync();
        Assert.NotEmpty(old);
        if (fault == Fault.ConnectionsClosed)
            await RabbitAsync("close_all_connections", "test");
        else
        {
            await RabbitAsync("stop_app");
            await Task.Delay(TimeSpan.FromSeconds(5));
            await RabbitAsync("start_app");
        }
        var clock = Stopwatch.StartNew();
        // The old connections must be gone, so that "after" cannot arrive on one of them.
        while ((await ConnectionsAsync()).Intersect(old).Any()) await Task.Delay(100);

        // The sender reconnects by itself. Its own time is reported apart from the time of "orders".
        while (true)
            try { await SendAsync("orders", new PlaceOrder("after")); break; }
            catch (Exception) when (clock.Elapsed < TimeSpan.FromSeconds(60)) { await Task.Delay(250); }
        var sent = clock.Elapsed;

        var back = await WithinAsync(() => _handled.Contains("after"), Window - clock.Elapsed);
        var time = clock.Elapsed;
        await Task.Delay(2000);
        Report(name, run, $"sent {sent.TotalSeconds:F1}s, orders {(back ? $"back after {time.TotalSeconds:F1}s" : $"NOT back in {time.TotalSeconds:F0}s")}, " +
                          $"health {service.CheckHealth().Status}, consumers {await ConsumersAsync()}, report started {_reportsStarted}x");

        // On one bus with a handler that ignores the token the result differs from run to run, so it is only reported.
        if (handler is not Handler.IgnoresToken) Assert.True(back);
        else
        {
            // Does everything come back once the handler ends?
            _hang.TrySetResult();
            clock.Restart();
            var both = await WithinAsync(() => _handled.Contains("after") && _handled.Contains("report-again"), TimeSpan.FromSeconds(60));
            var bothTime = clock.Elapsed;
            await Task.Delay(2000);
            Report(name, run, $"handler ended: both {(both ? $"back after {bothTime.TotalSeconds:F1}s" : "NOT back in 60s")}, health {service.CheckHealth().Status}, consumers {await ConsumersAsync()}");
            // Not asserted for 8.5.12: "orders" sometimes stayed without a consumer there.
            if (RabbitMqClientVersion.Current >= new Version(7, 3, 0)) Assert.True(both);
        }
    }

    void Orders(IRabbitMqBusFactoryConfigurator cfg) => cfg.ReceiveEndpoint("orders", endpoint =>
        endpoint.Handler<PlaceOrder>(context => { _handled.Enqueue(context.Message.Id); return Task.CompletedTask; }));

    void Reports(IRabbitMqBusFactoryConfigurator cfg, Handler handler) => cfg.ReceiveEndpoint("reports", endpoint =>
        endpoint.Handler<MakeReport>(async context =>
        {
            var delivery = Interlocked.Increment(ref _reportsStarted);
            if (handler == Handler.None) return;
            if (handler == Handler.ObservesToken) await _hang.Task.WaitAsync(context.CancellationToken);
            else if (handler == Handler.StopsWaitingAfter20Seconds) await _hang.Task.WaitAsync(TimeSpan.FromSeconds(20));
            else await _hang.Task;
            if (delivery > 1) _handled.Enqueue("report-again");
        }));

    async Task<IBusControl> StartAsync(Action<IRabbitMqBusFactoryConfigurator> configure)
    {
        var bus = Bus.Factory.CreateUsingRabbitMq(cfg =>
        {
            cfg.Host(_rabbit.Hostname, _rabbit.GetMappedPublicPort(5672), "/", h =>
            {
                h.Username(RabbitMqBuilder.DefaultUsername);
                h.Password(RabbitMqBuilder.DefaultPassword);
            });
            configure(cfg);
        });
        _buses.Add(bus);
        await bus.StartAsync(Limit());
        return bus;
    }

    async Task SendAsync<T>(string queue, T message) where T : class
    {
        var limit = new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
        await (await _sender.GetSendEndpoint(new Uri($"queue:{queue}"))).Send(message, limit);
    }

    async Task<string> RabbitAsync(params string[] command)
    {
        var result = await _rabbit.ExecAsync(["rabbitmqctl", .. command]);
        Assert.True(result.ExitCode == 0, result.Stderr);
        return result.Stdout;
    }

    async Task<string[]> ConnectionsAsync() =>
        (await RabbitAsync("-q", "list_connections", "pid", "--no-table-headers")).Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    // Queue and its number of consumers, as the broker sees them.
    async Task<string> ConsumersAsync() => string.Join(", ",
        (await RabbitAsync("-q", "list_queues", "name", "consumers", "--no-table-headers")).Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Trim().Replace('\t', '=')).Where(line => line.StartsWith("orders=") || line.StartsWith("reports=")).Order());

    void Report(string name, int run, string text) =>
        output.WriteLine($"RESULT {typeof(IBus).Assembly.GetName().Version} client {RabbitMqClientVersion.Current} | {name} #{run} | {text}");

    static CancellationToken Limit() => new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token;

    static async Task<bool> WithinAsync(Func<bool> done, TimeSpan limit)
    {
        for (var waited = Stopwatch.StartNew(); waited.Elapsed < limit; await Task.Delay(100))
            if (done()) return true;
        return done();
    }
}
