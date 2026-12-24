using System.Diagnostics.Metrics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>What the lag monitor says about a consumer that has read everything it can, on a topic with transactions.</summary>
[Collection(nameof(InfrastructureCollection))]
public sealed class TransactionMarkerTests : IDisposable
{
    private readonly Infrastructure _infra;
    private readonly ITestOutputHelper _output;
    private readonly KafkaOptions _options;
    private readonly ManualTime _clock = new();
    private readonly IAdminClient _admin;
    private readonly ConsumerLagMonitor _monitor;
    private readonly TopicPartition _tp;

    public TransactionMarkerTests(Infrastructure infra, ITestOutputHelper output)
    {
        _infra = infra;
        _output = output;
        _options = infra.NewKafkaOptions();
        _tp = new TopicPartition(_options.Topic, 1);
        _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _options.BootstrapServers }).Build();
        var meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>();
        _monitor = new ConsumerLagMonitor(_options, _clock, NullLogger<ConsumerLagMonitor>.Instance, meters);
    }

    [Theory]
    [InlineData("plain", IsolationLevel.ReadCommitted, false, 5, 0)]
    [InlineData("plain", IsolationLevel.ReadUncommitted, false, 5, 0)]
    [InlineData("committed", IsolationLevel.ReadCommitted, false, 5, 1)]
    [InlineData("committed", IsolationLevel.ReadUncommitted, false, 5, 1)]
    [InlineData("aborted", IsolationLevel.ReadCommitted, false, 3, 3)]
    [InlineData("aborted", IsolationLevel.ReadUncommitted, false, 5, 1)]
    [InlineData("open", IsolationLevel.ReadCommitted, false, 3, 2)]
    [InlineData("open", IsolationLevel.ReadUncommitted, false, 5, 0)]
    // the same consumer, but it also stores the offset of the end-of-partition event
    [InlineData("committed", IsolationLevel.ReadCommitted, true, 5, 0)]
    [InlineData("committed", IsolationLevel.ReadUncommitted, true, 5, 0)]
    [InlineData("aborted", IsolationLevel.ReadCommitted, true, 3, 0)]
    [InlineData("aborted", IsolationLevel.ReadUncommitted, true, 5, 0)]
    public async Task Consumer_that_has_read_everything(string ending, IsolationLevel level, bool storeEof, int expectedRead, long expectedLag)
    {
        await KafkaTopics.EnsureAsync(_options);
        var read = 0;
        using var stop = new CancellationTokenSource();
        var reader = Task.Run(() =>
        {
            using var c = new ConsumerBuilder<string, string>(new ConsumerConfig
            {
                BootstrapServers = _options.BootstrapServers, GroupId = _options.ConsumerGroup, AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true, EnableAutoOffsetStore = false, IsolationLevel = level, EnablePartitionEof = storeEof,
            }).Build();
            c.Subscribe(_options.Topic);
            while (!stop.IsCancellationRequested)
            {
                var r = c.Consume(TimeSpan.FromMilliseconds(100));
                if (r is null) continue;
                if (r.IsPartitionEOF) { c.StoreOffset(r.TopicPartitionOffset); continue; }
                Interlocked.Increment(ref read);
                c.StoreOffset(r);
            }
            c.Close();
        });

        using var plain = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        using var tx = Transactional();
        for (var i = 0; i < 3; i++) await plain.ProduceAsync(_tp, new Message<string, string> { Key = "k", Value = "before" });
        await EventuallyAsync(() => Task.FromResult(Volatile.Read(ref read) == 3)); // the consumer is live when the ending is written
        if (ending == "plain")
            for (var i = 0; i < 2; i++) await plain.ProduceAsync(_tp, new Message<string, string> { Key = "k", Value = "last" });
        else
        {
            tx.BeginTransaction();
            for (var i = 0; i < 2; i++) tx.Produce(_tp, new Message<string, string> { Key = "k", Value = "last" });
            tx.Flush(TimeSpan.FromSeconds(30));
            if (ending == "committed") tx.CommitTransaction(TimeSpan.FromSeconds(30));
            if (ending == "aborted") tx.AbortTransaction(TimeSpan.FromSeconds(30));
        }

        await Task.Delay(TimeSpan.FromSeconds(15)); // three auto-commit intervals
        var (lag, health) = await FiveQuietMinutesAsync($"{ending}, {level}, store EOF {storeEof}");
        _output.WriteLine($"  read {Volatile.Read(ref read)}");

        // One more plain message: does the alarm clear? (behind an open transaction it cannot)
        await plain.ProduceAsync(_tp, new Message<string, string> { Key = "k", Value = "next" });
        await Task.Delay(TimeSpan.FromSeconds(12));
        await ReadAsync();
        var after = await HealthAsync();
        _output.WriteLine($"  after one more plain message: {after.Status}: {after.Description}");
        stop.Cancel();
        await reader;

        Assert.Equal(expectedRead + (ending == "open" && level == IsolationLevel.ReadCommitted ? 0 : 1), read);
        Assert.Equal(expectedLag, lag);
        Assert.Equal(expectedLag == 0 ? HealthStatus.Healthy : HealthStatus.Degraded, health.Status);
        Assert.Equal(ending == "open" && level == IsolationLevel.ReadCommitted ? HealthStatus.Degraded : HealthStatus.Healthy, after.Status);
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 1)]
    public async Task The_consumer_of_this_service(bool transactional, long expectedLag)
    {
        await KafkaTopics.EnsureAsync(_options);
        var consumer = new OrderEventsConsumer(_options, new OrderSummaryProjector(_infra.Db), _infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            var id = Guid.NewGuid();
            var order = Guid.NewGuid();
            var message = new Message<string, string>
            {
                Key = order.ToString(),
                Value = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow)),
                Headers = new Headers { { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(id.ToString()) }, { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) } },
            };
            using var tx = Transactional();
            using var plain = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
            if (transactional)
            {
                tx.BeginTransaction();
                tx.Produce(_tp, message);
                tx.CommitTransaction(TimeSpan.FromSeconds(30));
            }
            else await plain.ProduceAsync(_tp, message);

            await EventuallyAsync(async () => await _infra.CountAsync($"select count(*) from processed_messages where message_id = '{id}'") == 1);
            await Task.Delay(TimeSpan.FromSeconds(15));
            var (lag, health) = await FiveQuietMinutesAsync($"service consumer, transactional {transactional}");
            Assert.Equal(expectedLag, lag);
            Assert.Equal(expectedLag == 0 ? HealthStatus.Healthy : HealthStatus.Degraded, health.Status);
        }
        finally { await consumer.StopAsync(default); }
    }

    private IProducer<string, string> Transactional()
    {
        var p = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers, TransactionalId = $"tx-{Guid.NewGuid():N}", TransactionTimeoutMs = 600_000,
        }).Build();
        p.InitTransactions(TimeSpan.FromSeconds(60));
        return p;
    }

    private async Task<(long Lag, HealthCheckResult Health)> FiveQuietMinutesAsync(string name)
    {
        await ReadAsync();
        for (var t = 0; t < 300; t += 10) { _clock.Now += TimeSpan.FromSeconds(10); await ReadAsync(); }
        var health = await HealthAsync();
        var lag = ((IReadOnlyDictionary<int, long>)health.Data["consumer_lag"])[1];
        var group = await _admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(_options.ConsumerGroup, [_tp])]);
        async Task<long> End(IsolationLevel l) => (await _admin.ListOffsetsAsync([new TopicPartitionOffsetSpec { TopicPartition = _tp, OffsetSpec = OffsetSpec.Latest() }],
            new ListOffsetsOptions { IsolationLevel = l })).ResultInfos.Single().TopicPartitionOffsetError.Offset.Value;
        _output.WriteLine($"RESULT {name}: committed {group.Single().Partitions.Single().Offset.Value}, end {await End(IsolationLevel.ReadUncommitted)}, last stable {await End(IsolationLevel.ReadCommitted)}, lag {lag}, {health.Status}: {health.Description}");
        return (lag, health);
    }

    private Task ReadAsync() => EventuallyAsync(async () =>
    {
        try { await _monitor.RefreshAsync(_admin); return true; }
        catch (KafkaException) { return false; }
    });

    private Task<HealthCheckResult> HealthAsync() => _monitor.CheckHealthAsync(new HealthCheckContext());

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(90);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in 90 s");
            await Task.Delay(250);
        }
    }

    public void Dispose() => _admin.Dispose();

    private sealed class ManualTime : TimeProvider
    {
        public DateTimeOffset Now = DateTimeOffset.UtcNow;
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
