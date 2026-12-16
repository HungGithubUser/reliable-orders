using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// auto.offset.reset for a consumer group with no committed offsets (a new service, a renamed group id), on a real broker.
/// librdkafka defaults to "largest" (latest): the group starts at the end of the partition, wherever that is at the moment
/// the partition is assigned, which can be after the consumer has already subscribed.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class OffsetResetTests(Infrastructure infra, ITestOutputHelper output)
{
    [Theory]
    [InlineData(null)]                       // the librdkafka default
    [InlineData(AutoOffsetReset.Earliest)]
    public async Task A_new_group_skips_what_was_produced_before_and_while_it_joined(AutoOffsetReset? reset)
    {
        var topic = await CreateTopicAsync();
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();

        // 10 messages exist before the new service starts.
        for (var i = 1; i <= 10; i++) await producer.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = $"before-{i}" });

        // The service starts: subscribe, and while the group join is still in progress, 10 more messages arrive.
        var config = new ConsumerConfig { BootstrapServers = infra.KafkaBootstrapServers, GroupId = $"g-{Guid.NewGuid():N}" };
        if (reset is not null) config.AutoOffsetReset = reset;
        var clock = Stopwatch.StartNew();
        double assignedAt = -1, joiningProducedAt = -1, firstConsumeReturnedAt = -1;
        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, _) => assignedAt = clock.Elapsed.TotalSeconds)
            .Build();
        consumer.Subscribe(topic);
        var joining = Task.Run(async () =>
        {
            for (var i = 1; i <= 10; i++) await producer.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = $"while-joining-{i}" });
            joiningProducedAt = clock.Elapsed.TotalSeconds;
        });

        var received = new List<string>();
        var idleUntil = DateTime.UtcNow.AddSeconds(15);
        var sentAfter = false;
        while (DateTime.UtcNow < idleUntil)
        {
            var r = consumer.Consume(TimeSpan.FromMilliseconds(200));
            if (firstConsumeReturnedAt < 0) firstConsumeReturnedAt = clock.Elapsed.TotalSeconds;
            if (r is not null) received.Add(r.Message.Value);
            if (!sentAfter && assignedAt >= 0 && clock.Elapsed.TotalSeconds > assignedAt + 2)
            {
                // Once the consumer is assigned and running, 10 more.
                await joining;
                for (var i = 1; i <= 10; i++) await producer.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = $"after-{i}" });
                sentAfter = true;
                idleUntil = DateTime.UtcNow.AddSeconds(5);
            }
        }
        consumer.Close();

        int Count(string prefix) => received.Count(v => v.StartsWith(prefix));
        output.WriteLine($"auto.offset.reset={(reset?.ToString() ?? "default")}: assigned at {assignedAt:F2} s, first Consume returned at {firstConsumeReturnedAt:F2} s, the 10 joining messages were written by {joiningProducedAt:F2} s; got before {Count("before-")}/10, while joining {Count("while-joining-")}/10, after {Count("after-")}/10");
        Assert.Equal(10, Count("after-"));
        if (reset == AutoOffsetReset.Earliest)
            Assert.Equal(30, received.Count);
        else
        {
            Assert.Equal(0, Count("before-"));             // a new group with the default skips everything that already existed
            Assert.True(Count("while-joining-") < 10, "and messages produced after Subscribe but before the assignment");
        }
    }

    async Task<string> CreateTopicAsync()
    {
        var topic = $"reset-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        return topic;
    }
}
