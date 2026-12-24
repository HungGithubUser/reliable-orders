using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;

namespace D48.KafkaIllegalGeneration;

public sealed class KafkaFixture : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithName($"d48-kafka-illegal-generation-{Guid.NewGuid():N}")
        .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1").WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1").Build();
    public string Bootstrap { get; private set; } = "";
    public async Task InitializeAsync() { await _kafka.StartAsync(); Bootstrap = _kafka.GetBootstrapAddress(); }
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    public async Task<string> TopicAsync(int partitions, int messagesPerPartition)
    {
        var topic = $"orders-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = Bootstrap }).Build();
        for (var p = 0; p < partitions; p++)
            for (var i = 0; i < messagesPerPartition; i++)
                await producer.ProduceAsync(new TopicPartition(topic, p), new Message<Null, string> { Value = $"p{p}-{i}" });
        return topic;
    }

    // The offset the group has saved, or -1001 (Unset) if it has none.
    public long Saved(string group, TopicPartition partition)
    {
        using var c = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = Bootstrap, GroupId = group }).Build();
        return c.Committed([partition], TimeSpan.FromSeconds(20)).Single().Offset.Value;
    }

    public static async Task UntilAsync(Func<bool> done, string what, int seconds = 45)
    {
        for (var until = DateTime.UtcNow.AddSeconds(seconds); !done(); await Task.Delay(50))
            if (DateTime.UtcNow > until) throw new TimeoutException($"waited {seconds} s for: {what}");
    }
}

// One group member with its own poll loop, no auto-commit. A handler that works in the background is a message in Handled that is not
// committed yet; Busy = the loop itself is blocked in a slow handler, so it does not poll.
public sealed class Member : IDisposable
{
    readonly CancellationTokenSource _stop = new();
    readonly Task _loop;
    readonly object _gate = new();
    HashSet<TopicPartition> _owned = [];
    int _revokes, _assigns;

    public string Name { get; }
    public IConsumer<Ignore, string> Consumer { get; }
    public volatile bool Busy;
    public Action<IConsumer<Ignore, string>>? OnRevoked;
    public ConcurrentQueue<TopicPartitionOffset> Handled { get; } = new();
    public ConcurrentQueue<string> Errors { get; } = new();
    public int Revokes => Volatile.Read(ref _revokes);
    public int Assigns => Volatile.Read(ref _assigns);
    public List<TopicPartition> Owned { get { lock (_gate) return [.. _owned]; } }

    public Member(string name, KafkaFixture kafka, string topic, string group)
    {
        Name = name;
        Consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = kafka.Bootstrap, GroupId = group, ClientId = name, EnableAutoCommit = false, AutoOffsetReset = AutoOffsetReset.Earliest,
            HeartbeatIntervalMs = 500,   // default 3000; only makes the member notice a rebalance sooner
        })
        .SetLogHandler((_, _) => { })
        .SetErrorHandler((_, e) => Errors.Enqueue($"{e.Code}: {e.Reason}"))
        .SetPartitionsAssignedHandler((_, p) => { lock (_gate) _owned = [.. p]; Interlocked.Increment(ref _assigns); })
        .SetPartitionsRevokedHandler((c, _) => { OnRevoked?.Invoke(c); lock (_gate) _owned = []; Interlocked.Increment(ref _revokes); })
        .Build();
        Consumer.Subscribe(topic);
        _loop = Task.Factory.StartNew(() =>
        {
            while (!_stop.IsCancellationRequested)
                if (Busy) Thread.Sleep(20);
                else
                    try { if (Consumer.Consume(100) is { } r) Handled.Enqueue(r.TopicPartitionOffset); }
                    catch (ConsumeException e) { Errors.Enqueue($"{e.Error.Code}: {e.Error.Reason}"); }
        }, TaskCreationOptions.LongRunning);
    }

    public void Commit(TopicPartitionOffset handled) => Consumer.Commit([new TopicPartitionOffset(handled.TopicPartition, handled.Offset + 1)]);
    public int Times(TopicPartitionOffset m) => Handled.Count(h => h.Equals(m));

    public void Dispose()
    {
        if (_stop.IsCancellationRequested) return;
        Busy = false;
        _stop.Cancel();
        _loop.Wait(TimeSpan.FromSeconds(20));
        Consumer.Close();
        Consumer.Dispose();
    }
}
