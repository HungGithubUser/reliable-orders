using System.Buffers.Binary;
using System.Text;
using Confluent.Kafka;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace SampleReview.Tests;

public class F7_OffsetCommitTests(ITestOutputHelper output) : ReviewTest
{
    private const int Messages = 2_000;

    [Fact]
    public async Task Offsets_are_not_committed_once_per_message()
    {
        await KafkaTopics.EnsureAsync(Options);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Options.BootstrapServers }).Build())
        {
            for (var i = 0; i < Messages; i++) producer.Produce(Options.Topic, OrderPlacedMessage(Guid.NewGuid()));
            producer.Flush(TimeSpan.FromSeconds(60));
        }

        await using (var app = NewReplica())
        {
            app.CreateClient();
            Assert.True(await WithinAsync(180, async () => await QueryAsync<long>("select count(*) from processed_messages") == Messages), "Not all messages were handled");
        } // a normal stop, which commits the last offsets

        var seconds = await QueryAsync<double>("select extract(epoch from max(processed_at) - min(processed_at))::float8 from processed_messages");
        var commits = CountOffsetCommits();
        output.WriteLine($"{Messages} messages, {commits} offset commits, {Messages / seconds:F0} messages per second");
        Assert.True(commits > 0, "No offset commit was found");
        Assert.True(commits < Messages / 10, $"Finding F7: {commits} offset commits for {Messages} messages");
    }

    /// <summary>The broker writes one record to the topic __consumer_offsets for every committed offset of a partition.</summary>
    private int CountOffsetCommits()
    {
        using var reader = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = Options.BootstrapServers,
            GroupId = "offset-commit-reader",
            EnablePartitionEof = true,
            EnableAutoCommit = false,
        }).Build();
        const int partitions = 50; // Kafka's default for this topic
        reader.Assign(Enumerable.Range(0, partitions).Select(p => new TopicPartitionOffset("__consumer_offsets", p, Offset.Beginning)));

        var commits = 0;
        for (var ended = 0; ended < partitions;)
        {
            var result = reader.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("Could not read __consumer_offsets");
            if (result.IsPartitionEOF) ended++;
            else if (result.Message.Value is not null && CommittingGroup(result.Message.Key) == Options.ConsumerGroup) commits++;
        }
        return commits;
    }

    /// <summary>A key starts with an int16 version (0 and 1 are offset commits), then the length and name of the consumer group.</summary>
    private static string? CommittingGroup(byte[] key) =>
        BinaryPrimitives.ReadInt16BigEndian(key) <= 1 ? Encoding.UTF8.GetString(key, 4, BinaryPrimitives.ReadInt16BigEndian(key.AsSpan(2))) : null;
}
