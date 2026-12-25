using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.RabbitMq;

namespace SourceClaims;

public record OrderPlaced(string Run);

// Two consumers of the same message: A succeeds, B always throws. How often does A run?
public sealed class RedeliveryTests(ITestOutputHelper output)
{
    static readonly ConcurrentQueue<(string Run, string Consumer, int Redelivery)> Calls = new();
    static readonly ConcurrentQueue<string> Faults = new();
    static void Note(string who, ConsumeContext<OrderPlaced> c) => Calls.Enqueue((c.Message.Run, who, c.Headers.Get<int>("MT-Redelivery-Count") ?? 0));

    public class A : IConsumer<OrderPlaced> { public Task Consume(ConsumeContext<OrderPlaced> c) { Note("A", c); return Task.CompletedTask; } }
    public class B : IConsumer<OrderPlaced> { public Task Consume(ConsumeContext<OrderPlaced> c) { Note("B", c); throw new InvalidOperationException("always"); } }
    public class F : IConsumer<Fault<OrderPlaced>> { public Task Consume(ConsumeContext<Fault<OrderPlaced>> c) { Faults.Enqueue(c.Message.Message.Run); return Task.CompletedTask; } }

    [Fact]
    public async Task A_redelivery_and_the_consumer_that_succeeded()
    {
        const string url = "https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/rabbitmq_delayed_message_exchange-4.1.0.ez";
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(60) };
        var plugin = await http.GetByteArrayAsync(url);
        Assert.Equal("567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87", Convert.ToHexStringLower(SHA256.HashData(plugin)));
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.1.8-alpine")
            .WithResourceMapping(plugin, "/opt/rabbitmq/plugins/rabbitmq_delayed_message_exchange-4.1.0.ez")
            .WithResourceMapping(Encoding.ASCII.GetBytes("[rabbitmq_prometheus,rabbitmq_delayed_message_exchange]."), "/etc/rabbitmq/enabled_plugins").Build();
        await rabbit.StartAsync();

        for (var run = 1; run <= 3; run++)
            foreach (var (setup, redelivery, oneEndpoint) in new[] { ("redelivery, one endpoint", true, true), ("no redelivery, one endpoint", false, true), ("redelivery, own endpoints", true, false) })
            {
                var name = $"{setup}, run {run}"; var q = $"q{Guid.NewGuid():N}";
                var services = new ServiceCollection();
                services.AddLogging(l => l.SetMinimumLevel(LogLevel.None));
                services.AddMassTransit(x =>
                {
                    x.AddConsumer<A>(); x.AddConsumer<B>(); x.AddConsumer<F>();
                    x.UsingRabbitMq((ctx, cfg) =>
                    {
                        cfg.Host(new Uri(rabbit.GetConnectionString()));
                        void Policy(IRabbitMqReceiveEndpointConfigurator e)
                        {
                            if (redelivery) e.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3)));
                            e.UseMessageRetry(r => r.Immediate(1));
                        }
                        if (oneEndpoint) cfg.ReceiveEndpoint(q, e => { Policy(e); e.ConfigureConsumer<A>(ctx); e.ConfigureConsumer<B>(ctx); });
                        else { cfg.ReceiveEndpoint(q + "-a", e => { Policy(e); e.ConfigureConsumer<A>(ctx); }); cfg.ReceiveEndpoint(q + "-b", e => { Policy(e); e.ConfigureConsumer<B>(ctx); }); }
                        cfg.ReceiveEndpoint(q + "-f", e => e.ConfigureConsumer<F>(ctx));
                    });
                });
                var provider = services.BuildServiceProvider();   // not disposed: MassTransit keeps the first logger factory in a static
                var bus = provider.GetRequiredService<IBusControl>();
                await bus.StartAsync(new CancellationTokenSource(TimeSpan.FromSeconds(60)).Token);
                await bus.Publish(new OrderPlaced(name));
                Assert.True(await Sh.Until(() => Faults.Contains(name), 40), "no fault seen");
                await Task.Delay(5000);
                await bus.StopAsync(new CancellationTokenSource(TimeSpan.FromSeconds(30)).Token);
                string Of(string who) => string.Join(",", Calls.Where(c => c.Run == name && c.Consumer == who).Select(c => c.Redelivery));
                int N(string who) => Calls.Count(c => c.Run == name && c.Consumer == who);
                output.WriteLine($"RESULT {name}: A ran {N("A")} (redelivery count {Of("A")}); B ran {N("B")} ({Of("B")}); faults {Faults.Count(f => f == name)}; MassTransit {typeof(IBusControl).Assembly.GetName().Version}, client {System.Diagnostics.FileVersionInfo.GetVersionInfo(typeof(RabbitMQ.Client.IConnection).Assembly.Location).ProductVersion}");
                Assert.Equal(redelivery && oneEndpoint ? 3 : 1, N("A"));
                Assert.Equal(redelivery ? 6 : 2, N("B"));
            }
    }
}
