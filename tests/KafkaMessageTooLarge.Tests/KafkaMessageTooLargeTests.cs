using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace KafkaMessageTooLarge.Tests;

/// <summary>
/// "Message size too large" on a real broker with Confluent.Kafka. Two different limits produce the same error code
/// (<see cref="ErrorCode.MsgSizeTooLarge"/>): the client's <c>message.max.bytes</c> (checked in Produce, before any
/// network call) and the topic's <c>max.message.bytes</c> (checked by the broker, per record batch, after compression).
/// The tests measure where each limit sits, what raising only one of them does, what compression changes, what happens
/// to the small messages around a rejected one, and what an ordered relay does with a message that can never be sent.
/// Every topic has one partition; payload bytes come from a seeded generator, so sizes are the same in every run.
/// </summary>
public sealed class KafkaMessageTooLargeTests(ITestOutputHelper output) : IAsyncLifetime
{
    const string Key = "order-1";                 // 7 bytes
    const int Raised = 10_000_000;                // "big enough" client message.max.bytes

    KafkaContainer _kafka = null!;
    string _bootstrap = "";

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        _bootstrap = _kafka.GetBootstrapAddress();
    }

    public async Task DisposeAsync() => await _kafka.DisposeAsync();

    sealed record Outcome(bool Ok, long Offset, ErrorCode Code, string Reason, bool IsLocalError, bool IsBrokerError, bool IsFatal, long ElapsedMs)
    {
        public override string ToString() => Ok
            ? $"ok offset={Offset}"
            : $"FAILED code={Code} reason='{Reason}' isLocalError={IsLocalError} isBrokerError={IsBrokerError} isFatal={IsFatal}";
    }

    // ---- 1. where the two limits sit ----------------------------------------------------------------------------

    [Fact]
    public async Task Client_default_limit_accepts_a_999_957_byte_value_and_rejects_one_byte_more()
    {
        var topic = await CreateTopicAsync(maxMessageBytes: 20_000_000);   // the broker is not the limit here
        using var producer = Producer(new ProducerConfig());               // message.max.bytes default
        var largest = await LargestAcceptedAsync(producer, topic, 900_000, 1_100_000);
        var tooBig = await SendAsync(producer, topic, Incompressible(largest + 1));
        output.WriteLine($"RESULT client default: largest value accepted={largest} bytes (key {Key.Length} bytes, no headers); one byte more: {tooBig}");

        Assert.Equal(999_957, largest);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, tooBig.Code);
    }

    [Fact]
    public async Task Broker_default_limit_accepts_a_1_048_509_byte_value_and_rejects_one_byte_more()
    {
        var topic = await CreateTopicAsync();                               // max.message.bytes default
        var topicLimit = await TopicConfigAsync(topic, "max.message.bytes");
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Raised });
        var largest = await LargestAcceptedAsync(producer, topic, 1_000_000, 1_100_000);
        var tooBig = await SendAsync(producer, topic, Incompressible(largest + 1));
        output.WriteLine($"RESULT broker default: topic max.message.bytes={topicLimit}; largest value accepted={largest} bytes; one byte more: {tooBig}");

        Assert.Equal("1048588", topicLimit);
        Assert.Equal(1_048_509, largest);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, tooBig.Code);
    }

    // ---- 2. the same error from two places ----------------------------------------------------------------------

    [Fact]
    public async Task With_defaults_the_error_says_Broker_but_no_broker_was_asked()
    {
        // Nothing listens on this port: whatever fails here failed inside the client.
        using var producer = Producer(new ProducerConfig { BootstrapServers = "127.0.0.1:1" });
        var result = await SendAsync(producer, "orders", Incompressible(1_200_000));
        output.WriteLine($"RESULT defaults, unreachable broker, 1.2 MB: {result} elapsedMs<{(result.ElapsedMs < 1000 ? "1000" : result.ElapsedMs.ToString())}");

        Assert.False(result.Ok);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, result.Code);
        Assert.Equal("Broker: Message size too large", result.Reason);
        Assert.False(result.IsLocalError);   // the Error object cannot tell the two rejections apart
        Assert.True(result.ElapsedMs < 1000);
    }

    [Fact]
    public void With_defaults_fire_and_forget_Produce_throws_from_the_call_itself()
    {
        using var producer = Producer(new ProducerConfig { BootstrapServers = "127.0.0.1:1" });
        Exception? thrown = null;
        try
        {
            producer.Produce("orders", Message(Incompressible(1_200_000)));     // no delivery handler
        }
        catch (Exception ex) { thrown = ex; }
        var code = (thrown as KafkaException)?.Error.Code;
        output.WriteLine($"RESULT fire-and-forget Produce, defaults, unreachable broker, 1.2 MB: exception={(thrown is null ? "none" : thrown.GetType().Name)} code={code}");

        Assert.IsType<ProduceException<string, byte[]>>(thrown);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, code);
    }

    [Fact]
    public async Task Raising_only_the_client_limit_moves_the_rejection_to_the_broker()
    {
        var topic = await CreateTopicAsync();
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Raised });
        var result = await SendAsync(producer, topic, Incompressible(1_200_000));
        var after = await SendAsync(producer, topic, Incompressible(1_000));
        output.WriteLine($"RESULT client raised only, 1.2 MB: {result}; next small message: {after}; in topic={ReadAll(topic).Count}");

        Assert.False(result.Ok);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, result.Code);
        Assert.True(after.Ok);
        Assert.Single(ReadAll(topic));
    }

    [Fact]
    public async Task Fire_and_forget_Produce_loses_the_broker_rejected_message_without_any_exception()
    {
        var topic = await CreateTopicAsync();
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Raised });
        Exception? thrown = null;
        int left;
        try
        {
            producer.Produce(topic, Message(Incompressible(1_200_000)));     // no delivery handler
        }
        catch (Exception ex) { thrown = ex; }
        left = producer.Flush(TimeSpan.FromSeconds(30));
        var inTopic = ReadAll(topic).Count;
        output.WriteLine($"RESULT fire-and-forget Produce, client raised only, 1.2 MB: exception={(thrown is null ? "none" : thrown.GetType().Name)} flushLeft={left} inTopic={inTopic}");

        Assert.Null(thrown);
        Assert.Equal(0, left);
        Assert.Equal(0, inTopic);
    }

    // ---- 3. the batch around a rejected message ------------------------------------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Small_messages_produced_around_a_too_large_one_are_all_delivered_and_the_rejected_one_leaves_a_gap(bool idempotent)
    {
        var topic = await CreateTopicAsync();
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Raised, LingerMs = 1000, EnableIdempotence = idempotent });
        await SendAsync(producer, topic, Incompressible(100), "warm-up");             // connection and metadata are warm
        var reports = new DeliveryReport<string, byte[]>[11];
        for (var i = 0; i < 11; i++)
        {
            var n = i;
            producer.Produce(topic, Message(Incompressible(n == 5 ? 1_200_000 : 1_000), $"order-{n}"), r => reports[n] = r);
        }
        var left = producer.Flush(TimeSpan.FromSeconds(30));
        var failedSmall = reports.Where((r, i) => i != 5 && r.Error.IsError).Count();
        var keysInTopic = ReadAll(topic).Select(r => Encoding.UTF8.GetString(r.Message.Key)).Where(k => k.StartsWith("order-")).ToList();
        var later = await SendAsync(producer, topic, Incompressible(1_000), "later");
        output.WriteLine($"RESULT batch of 5 small + 1.2 MB + 5 small, idempotence={idempotent}: big={reports[5].Error.Code} smallFailed={failedSmall}/10 " +
                         $"smallCodes=[{string.Join(",", reports.Where((r, i) => i != 5).Select(r => r.Error.Code).Distinct())}] inTopic=[{string.Join(",", keysInTopic)}] " +
                         $"flushLeft={left} laterSmall: {later}");

        Assert.Equal(ErrorCode.MsgSizeTooLarge, reports[5].Error.Code);
        Assert.Equal(0, left);
        Assert.True(later.Ok);
        Assert.Equal(["order-0", "order-1", "order-2", "order-3", "order-4", "order-6", "order-7", "order-8", "order-9", "order-10"], keysInTopic);
        Assert.Equal(0, failedSmall);   // librdkafka sent the 1.2 MB message in a request of its own
    }

    // ---- 4. compression ------------------------------------------------------------------------------------------

    [Fact]
    public async Task Compression_gets_a_3_MB_json_value_past_the_broker_limit_only_while_it_compresses_well()
    {
        var topic = await CreateTopicAsync();
        using var gzipRaised = Producer(new ProducerConfig { MessageMaxBytes = Raised, CompressionType = CompressionType.Gzip });
        using var gzipDefault = Producer(new ProducerConfig { CompressionType = CompressionType.Gzip });

        var json = await SendAsync(gzipRaised, topic, Compressible(3_000_000));
        var random = await SendAsync(gzipRaised, topic, Incompressible(3_000_000));
        var jsonClientDefault = await SendAsync(gzipDefault, topic, Compressible(3_000_000));
        var stored = ReadAll(topic);
        output.WriteLine($"RESULT gzip, client raised, topic default, 3 MB repetitive JSON: {json}");
        output.WriteLine($"RESULT gzip, client raised, topic default, 3 MB random bytes: {random}");
        output.WriteLine($"RESULT gzip, client DEFAULT, topic default, 3 MB repetitive JSON: {jsonClientDefault}");
        output.WriteLine($"RESULT gzip: messages in topic={stored.Count} valueBytes=[{string.Join(",", stored.Select(r => r.Message.Value.Length))}]");

        Assert.True(json.Ok);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, random.Code);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, jsonClientDefault.Code);   // the client checks the uncompressed size
        Assert.Equal([3_000_000], stored.Select(r => r.Message.Value.Length));
    }

    // ---- 5. the fix: raise both limits ----------------------------------------------------------------------------

    [Fact]
    public async Task Raising_the_topic_limit_and_the_client_limit_delivers_3_MB_and_a_default_consumer_reads_it()
    {
        var topic = await CreateTopicAsync();
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = 5_000_000 });
        var before = await SendAsync(producer, topic, Incompressible(3_000_000));

        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build())
            await admin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
            {
                [new ConfigResource { Type = ResourceType.Topic, Name = topic }] =
                    [new ConfigEntry { Name = "max.message.bytes", Value = "5000000", IncrementalOperation = AlterConfigOpType.Set }]
            });
        // The same producer instance, no restart. The broker applies a topic config change asynchronously: wait for it.
        var after = before;
        var attempts = 0;
        for (; attempts < 30 && !after.Ok; attempts++)
        {
            await Task.Delay(500);
            after = await SendAsync(producer, topic, Incompressible(3_000_000));
        }
        var tooBigForClient = await SendAsync(producer, topic, Incompressible(5_000_000));

        // A consumer with every size setting at its default (fetch.message.max.bytes is 1 MB).
        var read = ReadAll(topic);
        output.WriteLine($"RESULT fix: before topic change: {before}; after max.message.bytes=5000000: {after}; " +
                         $"5 MB with client limit 5000000: {tooBigForClient}; default consumer read {read.Count} message(s), valueBytes=[{string.Join(",", read.Select(r => r.Message.Value.Length))}]");

        Assert.Equal(ErrorCode.MsgSizeTooLarge, before.Code);
        Assert.True(after.Ok);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, tooBigForClient.Code);
        Assert.Equal([3_000_000], read.Select(r => r.Message.Value.Length));
    }

    [Fact]
    public async Task With_both_limits_at_5_000_000_the_client_passes_38_bytes_more_than_the_broker_takes_and_Produce_loses_such_a_value_silently()
    {
        const int Limit = 5_000_000;
        // Each limit on its own, measured the same way as the two defaults above.
        var roomyTopic = await CreateTopicAsync(maxMessageBytes: 20_000_000);
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Limit });
        var clientLargest = await LargestAcceptedAsync(producer, roomyTopic, 4_900_000, 5_000_000);
        var limitedTopic = await CreateTopicAsync(maxMessageBytes: Limit);
        using (var roomyProducer = Producer(new ProducerConfig { MessageMaxBytes = Raised }))
        {
            var brokerLargest = await LargestAcceptedAsync(roomyProducer, limitedTopic, 4_900_000, 5_000_000);
            output.WriteLine($"RESULT both limits {Limit}: largest value the client passes={clientLargest} bytes; largest value the broker accepts={brokerLargest} bytes; gap={clientLargest - brokerLargest} bytes");
            Assert.Equal(4_999_919, brokerLargest);
        }

        // Both limits together on a new topic: a value the client passes and the broker rejects.
        var topic = await CreateTopicAsync(maxMessageBytes: Limit);
        var inGap = Incompressible(clientLargest);
        Exception? thrown = null;
        try
        {
            producer.Produce(topic, Message(inGap));                          // no delivery handler
        }
        catch (Exception ex) { thrown = ex; }
        var left = producer.Flush(TimeSpan.FromSeconds(30));
        var inTopic = ReadAll(topic).Count;
        output.WriteLine($"RESULT both limits {Limit}, fire-and-forget Produce of {inGap.Length} bytes: exception={(thrown is null ? "none" : thrown.GetType().Name)} flushLeft={left} inTopic={inTopic}");

        DeliveryReport<string, byte[]>? report = null;
        producer.Produce(topic, Message(inGap), r => report = r);
        producer.Flush(TimeSpan.FromSeconds(30));
        var awaited = await SendAsync(producer, topic, inGap);
        Exception? overClient = null;
        try
        {
            producer.Produce(topic, Message(Incompressible(clientLargest + 1)));
        }
        catch (Exception ex) { overClient = ex; }
        output.WriteLine($"RESULT both limits {Limit}, {inGap.Length} bytes: Produce with a handler: report={report?.Error.Code}; ProduceAsync: {awaited}; " +
                         $"one byte more with Produce: exception={(overClient is null ? "none" : overClient.GetType().Name)}; inTopic={ReadAll(topic).Count}");

        Assert.Equal(4_999_957, clientLargest);
        Assert.Null(thrown);
        Assert.Equal(0, left);
        Assert.Equal(0, inTopic);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, report?.Error.Code);
        Assert.Equal(ErrorCode.MsgSizeTooLarge, awaited.Code);
        Assert.IsType<ProduceException<string, byte[]>>(overClient);
        Assert.Empty(ReadAll(topic));
    }

    // ---- 6. an ordered relay (outbox) and a message that can never be sent -----------------------------------------

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Ordered_relay_with_one_oversize_row(bool parkOversize)
    {
        var topic = await CreateTopicAsync();
        using var producer = Producer(new ProducerConfig { MessageMaxBytes = Raised });
        // 10 pending rows in order; row 3 is 1.2 MB.
        var pending = Enumerable.Range(0, 10).Select(i => (Id: i, Value: Incompressible(i == 3 ? 1_200_000 : 1_000))).ToList();
        var parked = new List<int>();
        var failedSends = 0;
        const int Passes = 5;
        for (var pass = 0; pass < Passes; pass++)
        {
            while (pending.Count > 0)
            {
                var row = pending[0];
                var sent = await SendAsync(producer, topic, row.Value, $"order-{row.Id}");
                if (sent.Ok) { pending.RemoveAt(0); continue; }
                failedSends++;
                if (parkOversize && sent.Code == ErrorCode.MsgSizeTooLarge)
                {
                    parked.Add(row.Id);          // a real relay marks the row failed and alerts
                    pending.RemoveAt(0);
                    continue;
                }
                break;                           // keep order: stop this pass, try the same row again next pass
            }
        }
        var delivered = ReadAll(topic).Count;
        output.WriteLine($"RESULT ordered relay, parkOversize={parkOversize}: passes={Passes} delivered={delivered}/10 failedSends={failedSends} stillPending={pending.Count} parked=[{string.Join(",", parked)}]");

        if (parkOversize)
        {
            Assert.Equal(9, delivered);
            Assert.Equal(1, failedSends);
            Assert.Empty(pending);
            Assert.Equal([3], parked);
        }
        else
        {
            Assert.Equal(3, delivered);
            Assert.Equal(Passes, failedSends);
            Assert.Equal(7, pending.Count);
        }
    }

    // ---- helpers ------------------------------------------------------------------------------------------------

    IProducer<string, byte[]> Producer(ProducerConfig config)
    {
        config.BootstrapServers ??= _bootstrap;
        config.Acks ??= Acks.All;
        return new ProducerBuilder<string, byte[]>(config).Build();
    }

    static Message<string, byte[]> Message(byte[] value, string key = Key) => new() { Key = key, Value = value };

    static async Task<Outcome> SendAsync(IProducer<string, byte[]> producer, string topic, byte[] value, string key = Key)
    {
        var sw = Stopwatch.StartNew();
        try
        {
            var report = await producer.ProduceAsync(topic, Message(value, key));
            return new Outcome(true, report.Offset.Value, ErrorCode.NoError, "", false, false, false, sw.ElapsedMilliseconds);
        }
        catch (ProduceException<string, byte[]> ex)
        {
            return new Outcome(false, -1, ex.Error.Code, ex.Error.Reason, ex.Error.IsLocalError, ex.Error.IsBrokerError, ex.Error.IsFatal, sw.ElapsedMilliseconds);
        }
    }

    /// <summary>Largest value size (bytes) the producer gets acknowledged, by bisection between a size that works and one that doesn't.</summary>
    async Task<int> LargestAcceptedAsync(IProducer<string, byte[]> producer, string topic, int ok, int tooBig)
    {
        Assert.True((await SendAsync(producer, topic, Incompressible(ok))).Ok);
        Assert.False((await SendAsync(producer, topic, Incompressible(tooBig))).Ok);
        while (tooBig - ok > 1)
        {
            var mid = ok + (tooBig - ok) / 2;
            if ((await SendAsync(producer, topic, Incompressible(mid))).Ok) ok = mid; else tooBig = mid;
        }
        return ok;
    }

    static byte[] Incompressible(int size)
    {
        var bytes = new byte[size];
        new Random(42).NextBytes(bytes);
        return bytes;
    }

    static byte[] Compressible(int size)
    {
        var line = Encoding.UTF8.GetBytes("{\"sku\":\"ABC-12345\",\"quantity\":1,\"unitPrice\":19.99,\"currency\":\"EUR\"},");
        var bytes = new byte[size];
        for (var i = 0; i < size; i++) bytes[i] = line[i % line.Length];
        return bytes;
    }

    Task<string> CreateTopicAsync(int? maxMessageBytes = null) => WithRetryAsync(async options =>
    {
        var topic = $"orders-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build();
        var spec = new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 };
        if (maxMessageBytes is { } max) spec.Configs = new Dictionary<string, string> { ["max.message.bytes"] = max.ToString() };
        await admin.CreateTopicsAsync([spec], options);
        return topic;
    });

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

    async Task<string> TopicConfigAsync(string topic, string name)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build();
        var result = await admin.DescribeConfigsAsync([new ConfigResource { Type = ResourceType.Topic, Name = topic }]);
        return result[0].Entries[name].Value;
    }

    List<ConsumeResult<byte[], byte[]>> ReadAll(string topic)
    {
        // Every size-related consumer setting is left at its default.
        using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = _bootstrap, GroupId = $"read-{Guid.NewGuid():N}", EnablePartitionEof = true
        }).Build();
        consumer.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var all = new List<ConsumeResult<byte[], byte[]>>();
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            var r = consumer.Consume(TimeSpan.FromSeconds(1));
            if (r is null) continue;
            if (r.IsPartitionEOF) break;
            all.Add(r);
        }
        return all;
    }
}
