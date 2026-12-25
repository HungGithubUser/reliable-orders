using System.Collections.Concurrent;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaFlow;
using Microsoft.Extensions.DependencyInjection;
using Testcontainers.Kafka;

namespace Proofs;

// KafkaFlow with manual message completion: the middleware stores the message, then calls Complete().
public class ManualCompletionTests : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
    public Task InitializeAsync() => _kafka.StartAsync();
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    [Fact]
    public async Task Message_whose_store_failed_once_is_tried_again_while_the_consumer_runs()
    {
        var topic = await TopicWithAsync("m1", "m2", "m3", "m4", "m5");
        var store = new Store { FailOnce = "m2" };
        await using var consumer = await StartAsync(topic, store);
        await UntilAsync(() => store.Saved.ContainsKey("m5"));
        await Task.Delay(TimeSpan.FromSeconds(30));
        Assert.True(store.Saved.ContainsKey("m2"),
            $"m2 failed once and was not tried again within 30 s. Saved: {Names(store)}. Committed offset: {Committed(topic)} of 5");
    }

    [Fact]
    public async Task Control_without_a_failure_all_messages_are_stored_and_committed()
    {
        var topic = await TopicWithAsync("m1", "m2", "m3", "m4", "m5");
        var store = new Store();
        await using var consumer = await StartAsync(topic, store);
        await UntilAsync(() => store.Saved.Count == 5 && Committed(topic) == 5);
        Assert.Equal(5, Committed(topic));
    }

    [Fact]
    public async Task Control_the_failed_message_comes_back_after_a_restart()
    {
        var topic = await TopicWithAsync("m1", "m2", "m3", "m4", "m5");
        var store = new Store { FailOnce = "m2" };
        await using (await StartAsync(topic, store))
        {
            await UntilAsync(() => store.Saved.ContainsKey("m5"));
            await Task.Delay(TimeSpan.FromSeconds(5));
        }
        Assert.False(store.Saved.ContainsKey("m2"));
        await using var second = await StartAsync(topic, store);
        await UntilAsync(() => store.Saved.ContainsKey("m2"));
        Assert.True(store.Saved.ContainsKey("m2"));
    }

    public sealed class Store
    {
        public string? FailOnce;
        public readonly ConcurrentDictionary<string, int> Saved = new();
        public void Save(string id)
        {
            if (id == FailOnce)
            {
                FailOnce = null;
                throw new TimeoutException("database not reachable");
            }
            Saved.AddOrUpdate(id, 1, (_, n) => n + 1);
        }
    }

    public sealed class StoreMiddleware(Store store) : IMessageMiddleware
    {
        public async Task Invoke(IMessageContext context, MiddlewareDelegate next)
        {
            store.Save(Encoding.UTF8.GetString((byte[])context.Message.Value));
            await next(context);
            context.ConsumerContext.Complete();
        }
    }

    sealed class Running(IKafkaBus bus, ServiceProvider services) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() { await bus.StopAsync(); await services.DisposeAsync(); }
    }

    async Task<IAsyncDisposable> StartAsync(string topic, Store store)
    {
        var services = new ServiceCollection().AddSingleton(store);
        services.AddKafka(k => k.AddCluster(c => c
            .WithBrokers([_kafka.GetBootstrapAddress()])
            .AddConsumer(x => x
                .Topic(topic).WithGroupId("g-" + topic)
                .WithAutoOffsetReset(KafkaFlow.AutoOffsetReset.Earliest)
                .WithAutoCommitIntervalMs(1000)
                .WithManualMessageCompletion()
                .WithWorkersCount(4).WithBufferSize(100)
                .AddMiddlewares(m => m.Add<StoreMiddleware>(MiddlewareLifetime.Message)))));
        var provider = services.BuildServiceProvider();
        var bus = provider.CreateKafkaBus();
        await bus.StartAsync();
        return new Running(bus, provider);
    }

    async Task<string> TopicWithAsync(params string[] messages)
    {
        var topic = "t" + Guid.NewGuid().ToString("N")[..8];
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress(), Acks = Confluent.Kafka.Acks.All }).Build();
        foreach (var m in messages)
            await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = "same-key", Value = Encoding.UTF8.GetBytes(m) });
        return topic;
    }

    long Committed(string topic)
    {
        using var c = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = _kafka.GetBootstrapAddress(), GroupId = "g-" + topic }).Build();
        return c.Committed([new(topic, 0)], TimeSpan.FromSeconds(10))[0].Offset.Value;
    }

    static string Names(Store s) => string.Join(",", s.Saved.Keys.Order());

    static async Task UntilAsync(Func<bool> done)
    {
        for (var i = 0; i < 120 && !done(); i++) await Task.Delay(500);
        Assert.True(done(), "condition not reached within a minute");
    }
}
