using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace D48.KafkaOtherTexts;

// "This instance has been fenced by a newer instance" (transactional producer) and "Offset out of range" (consumer):
// when does the text appear, and what happened to the messages?
public sealed class KafkaFixture : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithName($"d48-kafka-other-texts-{Guid.NewGuid():N}")
        .WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1").WithEnvironment("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1").Build();
    public string Bootstrap { get; private set; } = "";
    public async Task InitializeAsync() { await _kafka.StartAsync(); Bootstrap = _kafka.GetBootstrapAddress(); }
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();
}

public sealed class OtherTextsTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{
    static readonly TimeSpan T30 = TimeSpan.FromSeconds(30);
    static string Id(string prefix) => $"{prefix}-{Guid.NewGuid():N}";
    IAdminClient Admin() => new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Bootstrap }).Build();

    async Task<string> TopicAsync()
    {
        var topic = Id("orders");
        using var admin = Admin();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        return topic;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task F1_a_second_producer(bool sameId)
    {
        var name = sameId ? "F1 same TransactionalId" : "F1 control, other TransactionalId";
        var topic = await TopicAsync();
        var id = Id("t");
        ConcurrentQueue<string> errors = new();
        IProducer<Null, string> New(string transactionalId) => new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = kafka.Bootstrap, TransactionalId = transactionalId })
            .SetLogHandler((_, _) => { }).SetErrorHandler((_, e) => errors.Enqueue($"{e.Code}, fatal={e.IsFatal}: {e.Reason}")).Build();
        using var p1 = New(id);
        p1.InitTransactions(T30);
        p1.BeginTransaction();
        await p1.ProduceAsync(topic, new Message<Null, string> { Value = "from p1" });
        using var p2 = New(sameId ? id : Id("t"));
        p2.InitTransactions(T30);

        var thrown = Record.Exception(() => p1.CommitTransaction(T30));
        var next = thrown is null ? null : await Record.ExceptionAsync(() => p1.ProduceAsync(topic, new Message<Null, string> { Value = "p1 again" }));
        var (committed, all) = (Read(topic, IsolationLevel.ReadCommitted), Read(topic, IsolationLevel.ReadUncommitted));
        if (thrown is not null)
        {
            output.WriteLine($"TEXT {name}, CommitTransaction: {thrown.GetType().FullName}: {thrown.Message}");
            output.WriteLine($"TEXT {name}, next ProduceAsync: {next?.GetType().FullName}: {next?.Message}");
            foreach (var e in errors) output.WriteLine($"TEXT {name}, error handler: {e}");
        }
        output.WriteLine($"RESULT {name}: {(thrown as KafkaException)?.Error.Code.ToString() ?? "no exception"}, fatal={(thrown as KafkaException)?.Error.IsFatal}; read_committed sees {committed}, read_uncommitted sees {all}");

        Assert.Equal(1, all);
        if (sameId)
        {
            var e = Assert.IsAssignableFrom<KafkaException>(thrown);
            Assert.Equal(ErrorCode.Local_Fenced, e.Error.Code);
            Assert.True(e.Error.IsFatal);
            Assert.Contains("This instance has been fenced by a newer instance", string.Join("\n", errors.Append(e.Message).Append(next?.Message)));
            Assert.Equal(0, committed);
        }
        else { Assert.Null(thrown); Assert.Equal(1, committed); }
    }

    int Read(string topic, IsolationLevel level)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        { BootstrapServers = kafka.Bootstrap, GroupId = Id("read"), IsolationLevel = level, EnablePartitionEof = true }).Build();
        c.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        for (var n = 0; ;)
        {
            var r = c.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("no end of partition");
            if (r.IsPartitionEOF) return n;
            n++;
        }
    }

    // 10 messages, the group saved offset 2. deleted = messages 0 to 4 are removed (DeleteRecords; retention does the same).
    // Message 10 is sent 10 seconds after the start: does the consumer still work?
    [Theory]
    [InlineData(AutoOffsetReset.Error, true)]
    [InlineData(AutoOffsetReset.Earliest, true)]
    [InlineData(AutoOffsetReset.Latest, true)]
    [InlineData(AutoOffsetReset.Error, false)]
    [InlineData(AutoOffsetReset.Earliest, false)]
    [InlineData(AutoOffsetReset.Latest, false)]
    public async Task O_saved_offset_points_to_a_deleted_message(AutoOffsetReset reset, bool deleted)
    {
        var name = $"O {reset}, {(deleted ? "0 to 4 deleted" : "control, nothing deleted")}";
        var topic = await TopicAsync();
        var partition = new TopicPartition(topic, 0);
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = kafka.Bootstrap }).Build();
        for (var i = 0; i < 10; i++) await producer.ProduceAsync(topic, new Message<Null, string> { Value = $"{i}" });
        var config = new ConsumerConfig { BootstrapServers = kafka.Bootstrap, GroupId = Id("g"), EnableAutoCommit = false, AutoOffsetReset = reset };
        using (var setup = new ConsumerBuilder<Ignore, string>(config).Build()) setup.Commit([new TopicPartitionOffset(partition, 2)]);
        if (deleted) using (var admin = Admin()) await admin.DeleteRecordsAsync([new TopicPartitionOffset(partition, 5)]);

        ConcurrentQueue<string> log = new();
        using var consumer = new ConsumerBuilder<Ignore, string>(config).SetLogHandler((_, m) => log.Enqueue($"{m.Level} {m.Facility}: {m.Message}"))
            .SetErrorHandler((_, e) => log.Enqueue($"error handler {e.Code}: {e.Reason}")).Build();
        consumer.Subscribe(topic);
        List<string> got = [];
        List<ConsumeException> thrown = [];
        void Poll(int seconds)
        {
            for (var until = DateTime.UtcNow.AddSeconds(seconds); DateTime.UtcNow < until;)
                try { if (consumer.Consume(TimeSpan.FromMilliseconds(200)) is { } r) got.Add(r.Message.Value); }
                catch (ConsumeException e) { thrown.Add(e); }
        }
        Poll(10);
        await producer.ProduceAsync(topic, new Message<Null, string> { Value = "10" });
        Poll(6);
        consumer.Close();
        var inTopic = Read(topic, IsolationLevel.ReadCommitted);

        foreach (var e in thrown) output.WriteLine($"TEXT {name}: {e.GetType().FullName}: {e.Message}");
        foreach (var l in log) output.WriteLine($"LOG {name}: {l.Replace(topic, "<topic>")}");
        output.WriteLine($"RESULT {name}: {thrown.Count} exceptions [{string.Join(", ", thrown.Select(e => $"{e.Error.Code}, fatal={e.Error.IsFatal}"))}]; consumed [{string.Join(",", got)}]; {inTopic} messages in the topic at the end");

        Assert.Equal(deleted ? 6 : 11, inTopic);
        if (!deleted) { Assert.Empty(thrown); Assert.Equal(Enumerable.Range(2, 9).Select(i => $"{i}"), got); return; }
        switch (reset)
        {
            case AutoOffsetReset.Error:
                Assert.Equal(ErrorCode.Local_AutoOffsetReset, Assert.Single(thrown).Error.Code);
                Assert.Contains("Broker: Offset out of range", thrown[0].Message);
                Assert.Empty(got);
                break;
            case AutoOffsetReset.Earliest: Assert.Empty(thrown); Assert.Equal(["5", "6", "7", "8", "9", "10"], got); break;
            case AutoOffsetReset.Latest: Assert.Empty(thrown); Assert.Equal(["10"], got); break;
        }
    }
}
