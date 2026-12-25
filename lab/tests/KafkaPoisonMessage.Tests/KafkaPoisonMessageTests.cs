using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace KafkaPoisonMessage.Tests;

/// <summary>
/// One message that the value deserializer cannot read (a "poison pill"), on a real broker, with a typed
/// <c>IConsumer&lt;string, Order&gt;</c>. Confluent.Kafka throws <see cref="ConsumeException"/> with
/// <see cref="ErrorCode.Local_ValueDeserialization"/> from Consume. What happens next depends on the loop around it:
/// catch-and-continue skips the message for good, letting the process crash either skips it too (auto-commit) or
/// blocks the partition (commit after handling), and only an explicit dead-letter step keeps the bytes.
/// Every topic has one partition and 100 messages; the numbers in the test names are asserted.
/// </summary>
public sealed class KafkaPoisonMessageTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int MessageCount = 100;
    static readonly byte[] PoisonBytes = Encoding.UTF8.GetBytes("{\"orderId\": 40, \"amount\": ");   // truncated JSON

    KafkaContainer _kafka = null!;
    string _bootstrap = "";

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        _bootstrap = _kafka.GetBootstrapAddress();
    }

    public async Task DisposeAsync() => await _kafka.DisposeAsync();

    public sealed record Order(int OrderId, decimal Amount);

    sealed class OrderDeserializer : IDeserializer<Order>
    {
        static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
        public Order Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context) =>
            JsonSerializer.Deserialize<Order>(data, Options) ?? throw new JsonException("null order");
    }

    enum OnError { CatchAndContinue, Crash, DeadLetter }
    public enum Commits { AutoCommit, CommitAfterHandling, StoreOffsetAfterHandling }

    sealed record Run(List<int> Handled, int DeserializationErrors, ConsumeException? Crash);

    [Fact]
    public async Task Catch_and_continue_with_auto_commit_handles_99_and_commits_past_the_poison_message()
    {
        var (topic, group) = await SeedAsync(poisonAt: 40);
        var run = RunConsumer(topic, group, OnError.CatchAndContinue, Commits.AutoCommit);
        var committed = Committed(topic, group);
        Report("catch+continue, auto-commit", run, committed);

        Assert.Equal(99, run.Handled.Count);
        Assert.DoesNotContain(40, run.Handled);
        Assert.Equal(1, run.DeserializationErrors);
        Assert.Equal(100, committed);   // lag 0: nothing on the broker side shows a message was dropped
    }

    [Fact]
    public async Task Catch_and_continue_with_commit_after_handling_also_commits_past_it()
    {
        var (topic, group) = await SeedAsync(poisonAt: 40);
        var run = RunConsumer(topic, group, OnError.CatchAndContinue, Commits.CommitAfterHandling);
        var committed = Committed(topic, group);
        Report("catch+continue, Commit(result)", run, committed);

        Assert.Equal(99, run.Handled.Count);
        Assert.Equal(100, committed);   // committing message 41 covers the skipped message 40
    }

    [Fact]
    public async Task Catch_and_continue_when_the_poison_message_is_the_last_one_leaves_lag_1_and_reads_it_again_on_every_restart()
    {
        var (topic, group) = await SeedAsync(poisonAt: 99);
        var runs = new List<Run>();
        for (var i = 0; i < 3; i++)
        {
            runs.Add(RunConsumer(topic, group, OnError.CatchAndContinue, Commits.CommitAfterHandling));
            Report($"poison last, catch+continue, Commit(result), start {i + 1}", runs[i], Committed(topic, group));
        }

        Assert.Equal([99, 0, 0], runs.Select(r => r.Handled.Count));
        Assert.Equal([1, 1, 1], runs.Select(r => r.DeserializationErrors));
        Assert.Equal(99, Committed(topic, group));   // end offset is 100: lag stays 1 until another message arrives
    }

    [Fact]
    public async Task Letting_it_crash_with_auto_commit_skips_the_poison_message_on_restart()
    {
        var (topic, group) = await SeedAsync(poisonAt: 40);
        var first = RunConsumer(topic, group, OnError.Crash, Commits.AutoCommit);
        var committedAfterCrash = Committed(topic, group);
        Report("crash, auto-commit, start 1", first, committedAfterCrash);
        var second = RunConsumer(topic, group, OnError.Crash, Commits.AutoCommit);
        var committed = Committed(topic, group);
        Report("crash, auto-commit, start 2", second, committed);

        Assert.NotNull(first.Crash);
        Assert.Equal(ErrorCode.Local_ValueDeserialization, first.Crash!.Error.Code);
        Assert.Equal(40, first.Handled.Count);
        // librdkafka stored offset 41 when it handed the raw message over, before the deserializer ran;
        // Close() on the way out committed it.
        Assert.Equal(41, committedAfterCrash);
        Assert.Null(second.Crash);
        Assert.Equal(59, second.Handled.Count);
        Assert.Equal(41, second.Handled[0]);
        Assert.Equal(100, committed);
    }

    [Theory]
    [InlineData(Commits.CommitAfterHandling)]
    [InlineData(Commits.StoreOffsetAfterHandling)]
    public async Task Letting_it_crash_with_commit_after_handling_blocks_the_partition_60_messages_wait_behind_it(Commits commits)
    {
        var (topic, group) = await SeedAsync(poisonAt: 40);
        var runs = new List<Run>();
        for (var i = 0; i < 5; i++)
        {
            runs.Add(RunConsumer(topic, group, OnError.Crash, commits));
            Report($"crash, {commits}, start {i + 1}", runs[i], Committed(topic, group));
        }

        Assert.Equal([40, 0, 0, 0, 0], runs.Select(r => r.Handled.Count));
        Assert.All(runs, r => Assert.Equal(ErrorCode.Local_ValueDeserialization, r.Crash?.Error.Code));
        Assert.Equal(40, Committed(topic, group));   // lag 60, and it does not move
    }

    [Fact]
    public async Task Dead_lettering_the_raw_record_handles_98_keeps_both_poison_messages_byte_for_byte_and_commits_100()
    {
        var (topic, group) = await SeedAsync(40, 99);
        var run = RunConsumer(topic, group, OnError.DeadLetter, Commits.CommitAfterHandling);
        var committed = Committed(topic, group);
        Report("dead-letter, Commit(result)", run, committed);
        var dead = ReadAll(topic + ".dlt");
        foreach (var d in dead)
            output.WriteLine($"RESULT   dlt: key={Encoding.UTF8.GetString(d.Message.Key)} bytes={d.Message.Value.Length} " +
                             string.Join(" ", d.Message.Headers.Select(h => $"{h.Key}={Encoding.UTF8.GetString(h.GetValueBytes())}")));

        Assert.Equal(98, run.Handled.Count);
        Assert.Equal(2, run.DeserializationErrors);
        Assert.Equal(2, dead.Count);
        Assert.All(dead, d => Assert.Equal(PoisonBytes, d.Message.Value));
        Assert.Equal(["40", "99"], dead.Select(d => Encoding.UTF8.GetString(d.Message.Headers.GetLastBytes("dlt-original-offset"))));
        Assert.Equal(100, committed);   // lag 0 even though the last message was poison
    }

    // ---- the consumer loop under test -------------------------------------------------------------------------

    Run RunConsumer(string topic, string group, OnError onError, Commits commits)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _bootstrap,
            GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnablePartitionEof = true,                                           // lets the test stop at the end of the partition
            EnableAutoCommit = commits != Commits.CommitAfterHandling,           // default: true
            EnableAutoOffsetStore = commits != Commits.StoreOffsetAfterHandling  // default: true
        };
        var handled = new List<int>();
        var errors = 0;
        ConsumeException? crash = null;
        using var dlt = new ProducerBuilder<byte[], byte[]>(new ProducerConfig { BootstrapServers = _bootstrap, Acks = Acks.All }).Build();
        using var consumer = new ConsumerBuilder<string, Order>(config).SetValueDeserializer(new OrderDeserializer()).Build();
        consumer.Subscribe(topic);
        var deadline = DateTime.UtcNow.AddSeconds(60);
        try
        {
            while (DateTime.UtcNow < deadline)
            {
                ConsumeResult<string, Order>? result;
                try
                {
                    result = consumer.Consume(TimeSpan.FromSeconds(1));
                }
                catch (ConsumeException ex) when (ex.Error.Code == ErrorCode.Local_ValueDeserialization && onError != OnError.Crash)
                {
                    errors++;
                    if (onError == OnError.DeadLetter)
                    {
                        // ex.ConsumerRecord is the raw ConsumeResult<byte[], byte[]>: key, value, headers and position.
                        var raw = ex.ConsumerRecord;
                        var headers = new Headers();
                        foreach (var h in raw.Message.Headers ?? []) headers.Add(h.Key, h.GetValueBytes());
                        headers.Add("dlt-original-topic", Encoding.UTF8.GetBytes(raw.Topic));
                        headers.Add("dlt-original-partition", Encoding.UTF8.GetBytes(raw.Partition.Value.ToString()));
                        headers.Add("dlt-original-offset", Encoding.UTF8.GetBytes(raw.Offset.Value.ToString()));
                        headers.Add("dlt-error", Encoding.UTF8.GetBytes(ex.InnerException?.GetType().Name ?? ex.Error.Code.ToString()));
                        dlt.ProduceAsync(topic + ".dlt", new Message<byte[], byte[]> { Key = raw.Message.Key, Value = raw.Message.Value, Headers = headers })
                            .GetAwaiter().GetResult();   // acked by the broker before the offset moves
                        consumer.Commit([new TopicPartitionOffset(raw.TopicPartition, raw.Offset + 1)]);
                    }
                    continue;
                }
                if (result is null) continue;
                if (result.IsPartitionEOF) break;

                handled.Add(result.Message.Value.OrderId);   // "handle" the order
                if (commits == Commits.CommitAfterHandling) consumer.Commit(result);
                else if (commits == Commits.StoreOffsetAfterHandling) consumer.StoreOffset(result);
            }
        }
        catch (ConsumeException ex)
        {
            crash = ex;   // the loop ends here, as an unhandled exception would end the worker
        }
        finally
        {
            consumer.Close();   // what a finally block or a graceful host shutdown does; `using` alone does not call Close()
        }
        return new Run(handled, errors, crash);
    }

    // ---- helpers ------------------------------------------------------------------------------------------------

    // On a slow CI runner a new admin client sometimes never finds the controller. Setup only: try again with a new client and a new topic name.
    static async Task<T> WithRetryAsync<T>(Func<CreateTopicsOptions, Task<T>> createTopics)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await createTopics(new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(20) });
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_TimedOut && attempt < 3)
            {
                Console.WriteLine($"creating the topic timed out, attempt {attempt}");
            }
        }
    }

    async Task<(string Topic, string Group)> SeedAsync(params int[] poisonAt)
    {
        var topic = await WithRetryAsync(async options =>
        {
            var name = $"orders-{Guid.NewGuid():N}";
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build();
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = name, NumPartitions = 1, ReplicationFactor = 1 },
                new TopicSpecification { Name = name + ".dlt", NumPartitions = 1, ReplicationFactor = 1 }
            ], options);
            return name;
        });
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = _bootstrap, Acks = Acks.All }).Build();
        for (var i = 0; i < MessageCount; i++)
        {
            var value = poisonAt.Contains(i) ? PoisonBytes : JsonSerializer.SerializeToUtf8Bytes(new { orderId = i, amount = 10.5m + i });
            await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = $"order-{i}", Value = value });
        }
        return (topic, $"g-{Guid.NewGuid():N}");
    }

    long Committed(string topic, string group)
    {
        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig { BootstrapServers = _bootstrap, GroupId = group }).Build();
        return consumer.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(10))[0].Offset.Value;
    }

    List<ConsumeResult<byte[], byte[]>> ReadAll(string topic)
    {
        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = _bootstrap, GroupId = $"read-{Guid.NewGuid():N}", EnablePartitionEof = true
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var all = new List<ConsumeResult<byte[], byte[]>>();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var r = consumer.Consume(TimeSpan.FromSeconds(1));
            if (r is null) continue;
            if (r.IsPartitionEOF) break;
            all.Add(r);
        }
        return all;
    }

    void Report(string scenario, Run run, long committed) =>
        output.WriteLine($"RESULT {scenario}: handled={run.Handled.Count} deserializationErrors={run.DeserializationErrors} " +
                         $"crash={(run.Crash is null ? "no" : run.Crash.Error.Code.ToString())} committed={committed} lag={MessageCount - Math.Max(committed, 0)}");
}
