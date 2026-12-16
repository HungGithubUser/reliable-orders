using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// What the consumer's offset settings mean on a real broker: which offset gets committed when a handler has not
/// finished, and what a synchronous commit per message costs.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class OffsetCommitTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task With_default_settings_the_offset_of_an_unfinished_message_is_committed()
    {
        var topic = await CreateTopicWithMessagesAsync(10);
        var group = $"g-{Guid.NewGuid():N}";

        // The client's defaults: EnableAutoCommit = true and EnableAutoOffsetStore = true. The offset is stored as
        // soon as Consume returns the message, before the handler has done anything with it.
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AutoCommitIntervalMs = 100,
        }).Build();
        consumer.Subscribe(topic);

        for (var i = 0; i < 5; i++) consumer.Consume(TimeSpan.FromSeconds(30)); // offsets 0..4: handled
        var unfinished = consumer.Consume(TimeSpan.FromSeconds(30));            // offset 5: the handler is still running
        Assert.Equal(5, unfinished.Offset.Value);

        await Task.Delay(1000); // a background commit happens; if the process dies now, offset 5 is never seen again

        Assert.Equal(6, CommittedOffset(group, topic));
    }

    [Fact]
    public async Task With_manual_offset_store_only_finished_messages_are_committed()
    {
        var topic = await CreateTopicWithMessagesAsync(10);
        var group = $"g-{Guid.NewGuid():N}";

        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AutoCommitIntervalMs = 100,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false, // only offsets passed to StoreOffset are committed
        }).Build();
        consumer.Subscribe(topic);

        for (var i = 0; i < 5; i++) consumer.StoreOffset(consumer.Consume(TimeSpan.FromSeconds(30))); // handled
        var unfinished = consumer.Consume(TimeSpan.FromSeconds(30));
        Assert.Equal(5, unfinished.Offset.Value);

        await Task.Delay(1000);

        Assert.Equal(5, CommittedOffset(group, topic)); // a restart reads offset 5 again
    }

    [Fact]
    public async Task Without_a_seek_a_failed_message_is_skipped_by_the_next_stored_offset()
    {
        var topic = await CreateTopicWithMessagesAsync(10);
        var group = $"g-{Guid.NewGuid():N}";

        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AutoCommitIntervalMs = 100,
            EnableAutoOffsetStore = false,
        }).Build();
        consumer.Subscribe(topic);

        for (var i = 0; i < 5; i++) consumer.StoreOffset(consumer.Consume(TimeSpan.FromSeconds(30)));
        consumer.Consume(TimeSpan.FromSeconds(30));                         // offset 5: the handler throws, nothing stored
        consumer.StoreOffset(consumer.Consume(TimeSpan.FromSeconds(30)));   // offset 6 succeeds and is stored

        await Task.Delay(1000);

        Assert.Equal(7, CommittedOffset(group, topic)); // offset 5 is now behind the committed offset: lost
    }

    [Fact]
    public async Task Seeking_back_after_a_failure_reads_the_failed_message_again()
    {
        var topic = await CreateTopicWithMessagesAsync(10);
        var group = $"g-{Guid.NewGuid():N}";

        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            AutoCommitIntervalMs = 100,
            EnableAutoOffsetStore = false,
        }).Build();
        consumer.Subscribe(topic);

        for (var i = 0; i < 5; i++) consumer.StoreOffset(consumer.Consume(TimeSpan.FromSeconds(30)));
        var failed = consumer.Consume(TimeSpan.FromSeconds(30));
        consumer.Seek(failed.TopicPartitionOffset);                         // what OrderEventsConsumer does on failure
        var again = consumer.Consume(TimeSpan.FromSeconds(30));

        Assert.Equal(5, again.Offset.Value);
        await Task.Delay(1000);
        Assert.Equal(5, CommittedOffset(group, topic));
    }

    /// <summary>
    /// Benchmark, not a correctness test: a synchronous Commit per message against StoreOffset with background commits.
    /// Run with ORDERS_BENCH=1.
    /// </summary>
    [Fact]
    public async Task Benchmark_commit_per_message_against_stored_offsets()
    {
        if (Environment.GetEnvironmentVariable("ORDERS_BENCH") != "1")
        {
            output.WriteLine("Skipped: set ORDERS_BENCH=1 to run the offset commit benchmark.");
            return;
        }

        const int count = 5000;
        var topic = await CreateTopicWithMessagesAsync(count);
        for (var run = 1; run <= 2; run++)
        {
            var commit = Drain(topic, count, storeOnly: false);
            var store = Drain(topic, count, storeOnly: true);
            output.WriteLine($"run {run}: {count} messages, no-op handler: Commit per message {commit.TotalSeconds:F2} s ({count / commit.TotalSeconds:F0} msg/s), StoreOffset {store.TotalSeconds:F2} s ({count / store.TotalSeconds:F0} msg/s)");
        }
    }

    private TimeSpan Drain(string topic, int count, bool storeOnly)
    {
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = $"g-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = storeOnly,
            EnableAutoOffsetStore = false,
        }).Build();
        consumer.Subscribe(topic);

        var first = consumer.Consume(TimeSpan.FromSeconds(30)); // exclude the group join from the timing
        var sw = Stopwatch.StartNew();
        var result = first;
        for (var i = 0; i < count; i++)
        {
            if (i > 0) result = consumer.Consume(TimeSpan.FromSeconds(30));
            if (storeOnly) consumer.StoreOffset(result);
            else consumer.Commit(result);
        }
        sw.Stop();
        consumer.Close();
        return sw.Elapsed;
    }

    private async Task<string> CreateTopicWithMessagesAsync(int count)
    {
        var topic = $"offsets-{Guid.NewGuid():N}";
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);

        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        for (var i = 0; i < count; i++) producer.Produce(topic, new Message<Null, string> { Value = i.ToString() });
        producer.Flush(TimeSpan.FromSeconds(30));
        return topic;
    }

    private long CommittedOffset(string group, string topic)
    {
        using var c = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = infra.KafkaBootstrapServers, GroupId = group }).Build();
        return c.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(10))[0].Offset.Value;
    }
}
