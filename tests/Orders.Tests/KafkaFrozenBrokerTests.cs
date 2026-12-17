using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// Confluent.Kafka ProduceAsync while the broker is frozen (docker pause): the TCP connection stays open and nothing answers,
/// as in a hung VM or a network partition. How long does ProduceAsync wait, what does it throw, and is a message whose
/// ProduceAsync failed or was cancelled in the topic once the broker comes back?
/// Each test gets its own broker, so freezing it cannot disturb other tests.
/// </summary>
public sealed class KafkaFrozenBrokerTests(ITestOutputHelper output) : IAsyncLifetime
{
    private KafkaContainer _kafka = null!;
    private string _topic = null!;
    private readonly Stopwatch _clock = new();
    private readonly ConcurrentQueue<string> _logs = new();

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        _topic = $"frozen-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = _topic, NumPartitions = 1, ReplicationFactor = 1 }]);
                return;
            }
            catch (KafkaException) when (attempt < 5)
            {
                // A freshly started broker can answer "Failed while waiting for controller" for a few seconds.
                await Task.Delay(TimeSpan.FromSeconds(3));
            }
        }
    }

    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    [Theory]
    [InlineData(null)]   // librdkafka default: enable.idempotence=false
    [InlineData(true)]
    public async Task Default_message_timeout_ProduceAsync_is_still_pending_after_120_seconds_of_a_frozen_broker(bool? idempotent)
    {
        // No MessageTimeoutMs set: librdkafka's message.timeout.ms default (300000 ms per CONFIGURATION.md) applies.
        var config = new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress() };
        if (idempotent is not null) config.EnableIdempotence = idempotent;
        using var producer = BuildProducer(config);
        var label = $"Default timeout, idempotence={(idempotent?.ToString() ?? "default")}";
        output.WriteLine($"{label}: MessageTimeoutMs={(config.MessageTimeoutMs?.ToString() ?? "null")} in ProducerConfig, so librdkafka's default applies");
        await WarmUpAsync(producer);

        await _kafka.PauseAsync();
        _clock.Restart();
        var key = $"during-{Guid.NewGuid():N}";
        var produce = producer.ProduceAsync(_topic, new Message<string, string> { Key = key, Value = "v" });
        var finished = await Task.WhenAny(produce, Task.Delay(TimeSpan.FromSeconds(120))) == produce;
        output.WriteLine($"{label}, frozen broker: after {_clock.Elapsed.TotalSeconds:F1} s ProduceAsync is {(finished ? await DescribeAsync(produce) : "still pending")}");
        Assert.False(finished);

        await _kafka.UnpauseAsync();
        var unpausedAt = _clock.Elapsed;
        var done = await Task.WhenAny(produce, Task.Delay(TimeSpan.FromSeconds(120))) == produce;
        output.WriteLine($"{label}, after unpause: ProduceAsync {(done ? await DescribeAsync(produce) : "still pending")} {(_clock.Elapsed - unpausedAt).TotalSeconds:F1} s after unpause");
        Assert.True(done);
        Assert.Equal(PersistenceStatus.Persisted, (await produce).Status);

        var copies = await CopiesInTopicAfterUnpauseAsync(producer, key);
        output.WriteLine($"{label}: copies of the message in the topic after unpause: {copies}");
        DumpLogs();
        // Without idempotence, the retry after the 60 s request timeout wrote a second copy; with it, the broker dropped the duplicate.
        Assert.Equal(idempotent == true ? 1 : 2, LastCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_ProduceAsync_that_timed_out_on_a_frozen_broker_is_in_the_topic_afterwards(bool idempotent)
    {
        using var producer = BuildProducer(new ProducerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            MessageTimeoutMs = 10_000,
            EnableIdempotence = idempotent,
            Debug = "msg,protocol",                                 // to see how librdkafka classifies the timeout
        });
        await WarmUpAsync(producer);

        await _kafka.PauseAsync();
        _clock.Restart();
        var key = $"during-{Guid.NewGuid():N}";
        var produce = producer.ProduceAsync(_topic, new Message<string, string> { Key = key, Value = "v" });
        var finished = await Task.WhenAny(produce, Task.Delay(TimeSpan.FromSeconds(60))) == produce;
        var outcome = finished ? await DescribeAsync(produce) : "still pending";
        output.WriteLine($"MessageTimeoutMs=10000 idempotence={idempotent}: ProduceAsync {outcome} after {_clock.Elapsed.TotalSeconds:F1} s");
        var failure = await Assert.ThrowsAsync<ProduceException<string, string>>(() => produce);
        Assert.Equal(ErrorCode.Local_MsgTimedOut, failure.Error.Code);
        Assert.Equal(PersistenceStatus.NotPersisted, failure.DeliveryResult.Status); // what the delivery report says...

        await Task.Delay(TimeSpan.FromSeconds(5)); // stay frozen a little longer, then recover
        await _kafka.UnpauseAsync();

        var copies = await CopiesInTopicAfterUnpauseAsync(producer, key);
        output.WriteLine($"MessageTimeoutMs=10000 idempotence={idempotent}: copies of the timed-out message in the topic after unpause: {copies}");
        output.WriteLine($"Native librdkafka version: {Library.VersionString}");
        foreach (var l in _logs.Where(l => l.Contains("MSGSET") || l.Contains("ersist") || l.Contains("actions") || l.Contains("Timed out") || l.Contains("TIMEOUT")).Take(15))
            output.WriteLine($"Debug {l}");
        DumpLogs();
        Assert.Equal(1, LastCount); // ...and yet the message is in the topic
    }

    [Fact]
    public async Task A_ProduceAsync_cancelled_after_5_seconds_on_a_frozen_broker_is_still_delivered()
    {
        using var producer = BuildProducer(new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress() });
        await WarmUpAsync(producer);

        await _kafka.PauseAsync();
        _clock.Restart();
        var key = $"during-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var produce = producer.ProduceAsync(_topic, new Message<string, string> { Key = key, Value = "v" }, cts.Token);
        var finished = await Task.WhenAny(produce, Task.Delay(TimeSpan.FromSeconds(60))) == produce;
        var outcome = finished ? await DescribeAsync(produce) : "still pending";
        output.WriteLine($"Token 5 s, default config: ProduceAsync {outcome} after {_clock.Elapsed.TotalSeconds:F1} s; messages still in the producer's queue: {producer.Flush(TimeSpan.Zero)}");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => produce);

        await Task.Delay(TimeSpan.FromSeconds(5));
        await _kafka.UnpauseAsync();

        var copies = await CopiesInTopicAfterUnpauseAsync(producer, key);
        output.WriteLine($"Token 5 s, default config: copies of the cancelled message in the topic after unpause: {copies}");
        DumpLogs();
        Assert.Equal(1, LastCount); // cancelling the token did not stop the delivery
    }

    IProducer<string, string> BuildProducer(ProducerConfig config) =>
        new ProducerBuilder<string, string>(config)
            .SetLogHandler((_, m) => _logs.Enqueue($"{_clock.Elapsed.TotalSeconds,6:F1} s {m.Level} {m.Facility}: {m.Message}"))
            .SetErrorHandler((_, e) => _logs.Enqueue($"{_clock.Elapsed.TotalSeconds,6:F1} s error {e.Code} fatal={e.IsFatal}: {e.Reason}"))
            .Build();

    async Task WarmUpAsync(IProducer<string, string> producer)
    {
        // Connection and metadata are in place before the freeze, as in a running service.
        var r = await producer.ProduceAsync(_topic, new Message<string, string> { Key = "warm-up", Value = "v" });
        Assert.Equal(PersistenceStatus.Persisted, r.Status);
    }

    static async Task<string> DescribeAsync(Task<DeliveryResult<string, string>> produce)
    {
        try
        {
            var r = await produce;
            return $"completed (Status={r.Status}, offset {r.Offset.Value})";
        }
        catch (ProduceException<string, string> e)
        {
            return $"threw ProduceException (Error.Code={e.Error.Code}, IsFatal={e.Error.IsFatal}, DeliveryResult.Status={e.DeliveryResult?.Status}, reason \"{e.Error.Reason}\")";
        }
        catch (Exception e)
        {
            return $"threw {e.GetType().Name}";
        }
    }

    /// <summary>After unpause: produce a sentinel to prove the broker is back, then read the topic from the start with a new group.</summary>
    async Task<string> CopiesInTopicAfterUnpauseAsync(IProducer<string, string> producer, string key)
    {
        var sentinelKey = $"after-{Guid.NewGuid():N}";
        string sentinel;
        using (var cts = new CancellationTokenSource(TimeSpan.FromSeconds(90)))
        {
            sentinel = await DescribeAsync(producer.ProduceAsync(_topic, new Message<string, string> { Key = sentinelKey, Value = "v" }, cts.Token));
        }
        Assert.StartsWith("completed", sentinel); // the same producer works again after the outage
        producer.Flush(TimeSpan.FromSeconds(30));

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId = $"g-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(_topic);
        var keys = new List<string>();
        var offsets = new List<long>();
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            var r = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (r is null) continue;
            keys.Add(r.Message.Key);
            if (r.Message.Key == key) offsets.Add(r.Offset.Value);
            if (r.Message.Key == sentinelKey) deadline = DateTime.UtcNow.AddSeconds(3);
        }
        consumer.Close();
        Assert.Contains(sentinelKey, keys);
        LastCount = keys.Count(k => k == key);
        return $"{LastCount} at offset(s) [{string.Join(", ", offsets)}] (sentinel produced after unpause: {sentinel}; {keys.Count} messages in topic incl. warm-up)";
    }

    int LastCount { get; set; }

    void DumpLogs()
    {
        var lines = _logs.ToArray();
        output.WriteLine($"Librdkafka log lines: {lines.Length}");
        foreach (var l in lines.Take(12)) output.WriteLine($"Log {l}");
    }
}
