using System.Buffers.Binary;
using System.Text;
using Confluent.Kafka;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

public class F7_CommitPerMessageTests(ITestOutputHelper output) : S13
{
    private const int Messages = 2_000;

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Offsets_are_not_committed_once_per_message(int partitions)
    {
        await KafkaTopics.EnsureAsync(Options);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Options.BootstrapServers }).Build())
        {
            for (var i = 0; i < Messages; i++) producer.Produce(new TopicPartition(Options.Topic, i % partitions), PlacedMessage(Guid.NewGuid()));
            producer.Flush(TimeSpan.FromSeconds(60));
        }

        await using (var app = NewApp())
        {
            app.CreateClient();
            Assert.True(await WithinAsync(TimeSpan.FromMinutes(3), async () => await ScalarAsync<long>("select count(*) from processed_messages") == Messages), "Not all messages were handled");
        } // a normal stop, which commits what is left

        var seconds = await ScalarAsync<double>("select extract(epoch from max(processed_at) - min(processed_at))::float8 from processed_messages");
        var commits = CommitRecords();
        output.WriteLine($"RESULT partitions={partitions} messages={Messages} commits={commits} rate={Messages / seconds:F0}/s");
        Assert.True(commits < Messages / 10, $"{commits} offset commits for {Messages} messages");
    }

    /// <summary>The broker writes one record to __consumer_offsets for each committed partition offset.</summary>
    private int CommitRecords()
    {
        using var reader = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = Options.BootstrapServers, GroupId = $"reader-{Guid.NewGuid():N}", EnablePartitionEof = true, EnableAutoCommit = false,
        }).Build();
        reader.Assign(Enumerable.Range(0, 50).Select(p => new TopicPartitionOffset("__consumer_offsets", p, Offset.Beginning)));
        var count = 0;
        for (var ended = 0; ended < 50;)
        {
            var result = reader.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("Could not read __consumer_offsets");
            if (result.IsPartitionEOF) { ended++; continue; }
            var key = result.Message.Key; // int16 version (0 and 1 = offset commit), int16 length, group
            if (BinaryPrimitives.ReadInt16BigEndian(key) > 1 || result.Message.Value is null) continue;
            if (Encoding.UTF8.GetString(key, 4, BinaryPrimitives.ReadInt16BigEndian(key.AsSpan(2))) == Options.ConsumerGroup) count++;
        }
        return count;
    }
}
