using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// Per-key ordering in Kafka holds only while a key always lands on the same partition. These tests measure, on a real
/// broker, how many keys move when partitions are added, that a producer already running keeps the old mapping until
/// its metadata refresh, and how many keys a .NET producer and a Java producer place on different partitions.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class PartitionKeyTests(Infrastructure infra, ITestOutputHelper output)
{
    static readonly string[] Keys = Enumerable.Range(1, 1000).Select(i => $"order-{i}").ToArray();

    [Fact]
    public async Task Adding_partitions_moves_keys_to_other_partitions()
    {
        var topic = await CreateTopicAsync(3);
        var before = await PartitionsOfAsync(topic);

        await AddPartitionsAsync(topic, 6);
        var after = await PartitionsOfAsync(topic); // a producer started after the change

        var moved = Keys.Count(k => before[k] != after[k]);
        output.WriteLine($"3 -> 6 partitions: {moved} of {Keys.Length} keys moved");
        Assert.True(moved > 0);
    }

    [Fact]
    public async Task A_producer_that_was_already_running_keeps_the_old_mapping_for_a_while()
    {
        var topic = await CreateTopicAsync(3);
        using var running = BuildProducer();
        var before = await PartitionsOfAsync(topic, running);

        await AddPartitionsAsync(topic, 6);
        var runningAfter = await PartitionsOfAsync(topic, running); // same instance, right after the change
        var fresh = await PartitionsOfAsync(topic);                 // a new instance, e.g. a pod that just started

        var runningMoved = Keys.Count(k => before[k] != runningAfter[k]);
        var disagree = Keys.Count(k => runningAfter[k] != fresh[k]);
        output.WriteLine($"running producer: {runningMoved} keys moved; running vs new producer disagree on {disagree} keys");
        Assert.Equal(0, runningMoved);  // still hashing over 3 partitions (metadata refresh every 5 minutes by default)
        Assert.True(disagree > 0);      // two instances of the same service now split the same keys
    }

    [Fact]
    public async Task The_dotnet_default_partitioner_and_the_java_default_place_keys_differently()
    {
        var topic = await CreateTopicAsync(6);
        var dotnetDefault = await PartitionsOfAsync(topic);                                  // librdkafka default: consistent_random (CRC32)
        var javaCompatible = await PartitionsOfAsync(topic, BuildProducer(Partitioner.Murmur2Random));

        var differ = Keys.Count(k => dotnetDefault[k] != javaCompatible[k]);
        output.WriteLine($"6 partitions: CRC32 and murmur2 disagree on {differ} of {Keys.Length} keys");
        Assert.True(differ > Keys.Length / 2);
    }

    IProducer<string, string> BuildProducer(Partitioner? partitioner = null) =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            Partitioner = partitioner,
        }).Build();

    async Task<Dictionary<string, int>> PartitionsOfAsync(string topic, IProducer<string, string>? producer = null)
    {
        var owned = producer is null;
        producer ??= BuildProducer();
        try
        {
            var results = await Task.WhenAll(Keys.Select(k => producer.ProduceAsync(topic, new Message<string, string> { Key = k, Value = "x" })));
            return results.ToDictionary(r => r.Message.Key, r => r.Partition.Value);
        }
        finally
        {
            if (owned) producer.Dispose();
        }
    }

    async Task<string> CreateTopicAsync(int partitions)
    {
        var topic = $"keys-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return topic;
    }

    async Task AddPartitionsAsync(string topic, int total)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreatePartitionsAsync([new PartitionsSpecification { Topic = topic, IncreaseTo = total }]);
        await Task.Delay(1000); // let the new partitions get leaders before a new producer asks for metadata
    }
}
