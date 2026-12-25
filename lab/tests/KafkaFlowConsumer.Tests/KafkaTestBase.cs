using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;

namespace KafkaFlowConsumer.Tests;

/// <summary>One Kafka broker, one topic and one consumer group per test class, so the classes can run side by side.</summary>
public abstract class KafkaTestBase(int partitions) : IAsyncLifetime
{
    const string Topic = "orders", Group = "order-handlers";

    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
    readonly List<ConsumerProcess> _consumers = [];
    int _produced;
    DateTime _lastProduced;

    protected int Produced => _produced;

    public async Task InitializeAsync()
    {
        await _kafka.StartAsync();
        using var admin = Admin();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = Topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
                return;
            }
            catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists)) { return; }
            catch (KafkaException) when (attempt < 5) { await Task.Delay(TimeSpan.FromSeconds(3)); }   // a fresh broker may not be ready
        }
    }

    public async Task DisposeAsync()
    {
        foreach (var consumer in _consumers) consumer.Dispose();
        await _kafka.DisposeAsync();
    }

    protected ConsumerProcess StartConsumer(ConsumerSettings settings)
    {
        var consumer = new ConsumerProcess(_kafka.GetBootstrapAddress(), Topic, Group, settings);
        _consumers.Add(consumer);
        return consumer;
    }

    /// <summary>100 keys in turn, spread evenly over the partitions.</summary>
    protected void Produce(int count)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig
            { BootstrapServers = _kafka.GetBootstrapAddress(), EnableIdempotence = true }).Build();
        var failed = 0;
        for (var i = 0; i < count; i++, _produced++)
        {
            var key = _produced % 100;
            producer.Produce(new TopicPartition(Topic, key % partitions),
                new Message<string, string> { Key = $"order-{key:D2}", Value = JsonSerializer.Serialize(new OrderPlaced(_produced)) },
                report => { if (report.Error.IsError) Interlocked.Increment(ref failed); });
        }
        producer.Flush(TimeSpan.FromSeconds(60));
        _lastProduced = DateTime.UtcNow;
        Assert.Equal(0, failed);
    }

    /// <summary>Messages that no consumer has finished handling, as (partition, offset).</summary>
    protected (int Partition, long Offset)[] NeverHandled()
    {
        var handled = AllEvents().Where(e => e.Done).Select(e => (e.Partition, e.Offset)).ToHashSet();
        return [.. from partition in Enumerable.Range(0, partitions)
                   from offset in Enumerable.Range(0, _produced / partitions)
                   where !handled.Contains((partition, offset))
                   select (partition, (long)offset)];
    }

    protected int HandledAgain() =>
        AllEvents().Where(e => !e.Done).GroupBy(e => (e.Partition, e.Offset)).Sum(starts => starts.Count() - 1);

    /// <summary>The group's committed offset per partition; 0 where nothing is committed yet.</summary>
    protected async Task<long[]> CommittedAsync()
    {
        using var reader = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = _kafka.GetBootstrapAddress(), GroupId = Group }).Build();
        var all = Enumerable.Range(0, partitions).Select(p => new TopicPartition(Topic, p)).ToList();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return [.. reader.Committed(all, TimeSpan.FromSeconds(10)).OrderBy(p => p.Partition.Value).Select(p => Math.Max(0, p.Offset.Value))];
            }
            catch (KafkaException) when (attempt < 10) { await Task.Delay(1000); }
        }
    }

    /// <summary>
    /// Waits until the consumers have nothing left to do: no handler is running, and nothing has been produced or handled
    /// for 15 s, three times the commit interval. Waiting for "every message handled" would never end in a test that
    /// loses some.
    /// </summary>
    protected async Task WaitUntilIdleAsync() => await WaitUntilAsync(() =>
    {
        var events = _consumers.Where(c => !c.Killed).SelectMany(c => c.Events).ToList();
        return events.Count > 0
            && events.Count(e => e.Done) * 2 == events.Count
            && DateTime.UtcNow - events.Max(e => e.At) > TimeSpan.FromSeconds(15)
            && DateTime.UtcNow - _lastProduced > TimeSpan.FromSeconds(15);
    }, seconds: 300);

    protected async Task WaitUntilAsync(Func<bool> condition, int seconds)
    {
        for (var clock = Stopwatch.StartNew(); !condition(); await Task.Delay(50))
            if (clock.Elapsed.TotalSeconds > seconds)
                throw new TimeoutException($"Not reached in {seconds} s. Last consumer log:{Environment.NewLine}{_consumers.LastOrDefault()?.Log}");
    }

    IEnumerable<HandlerEvent> AllEvents() => _consumers.SelectMany(c => c.Events);

    IAdminClient Admin() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
}
