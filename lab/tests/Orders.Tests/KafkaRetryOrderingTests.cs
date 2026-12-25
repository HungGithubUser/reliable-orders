using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// librdkafka retries on its own. With enable.idempotence=false (the default) CONFIGURATION.md warns that retrying "may cause
/// reordering". What does a retry after a frozen broker do to 50 messages sent to one partition, one message per request?
/// The broker is frozen with docker pause for 70 s, longer than socket.timeout.ms (60 s), so in-flight requests time out and
/// are retried on a new connection; then the topic is read back in partition order.
/// </summary>
public sealed class KafkaRetryOrderingTests(ITestOutputHelper output) : IAsyncLifetime
{
    private KafkaContainer _kafka = null!;
    private string _topic = null!;

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        _topic = $"order-{Guid.NewGuid():N}";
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
                await Task.Delay(TimeSpan.FromSeconds(3));   // a fresh broker can be briefly unable to create topics
            }
        }
    }

    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    const int Count = 50;

    [Theory]
    [InlineData(false)]   // librdkafka default
    [InlineData(true)]
    public async Task Fifty_messages_sent_while_the_broker_is_frozen(bool idempotent)
    {
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            EnableIdempotence = idempotent,
            BatchNumMessages = 1,                 // one message per produce request, so each is its own in-flight request
            LingerMs = 0,
        }).Build();
        var warm = await producer.ProduceAsync(_topic, new Message<Null, string> { Value = "warm-up" });
        Assert.Equal(PersistenceStatus.Persisted, warm.Status);

        await _kafka.PauseAsync();
        var clock = Stopwatch.StartNew();
        var sends = Enumerable.Range(0, Count)
            .Select(i => producer.ProduceAsync(_topic, new Message<Null, string> { Value = i.ToString() }))
            .ToArray();
        await Task.Delay(TimeSpan.FromSeconds(70));
        await _kafka.UnpauseAsync();

        var all = Task.WhenAll(sends);
        await Task.WhenAny(all, Task.Delay(TimeSpan.FromSeconds(120)));
        var persisted = sends.Count(t => t.IsCompletedSuccessfully && t.Result.Status == PersistenceStatus.Persisted);
        var failed = sends.Count(t => t.IsFaulted);
        var reportedOffsets = sends.Where(t => t.IsCompletedSuccessfully).Select(t => t.Result.Offset.Value).ToArray();
        var reportedInOrder = reportedOffsets.Zip(reportedOffsets.Skip(1)).All(p => p.First < p.Second);
        var doneAfter = clock.Elapsed.TotalSeconds;

        // Read the partition back in offset order.
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            GroupId = $"g-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(_topic);
        var values = new List<int>();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var r = consumer.Consume(TimeSpan.FromSeconds(1));
            if (r is null) { if (values.Count >= Count) break; continue; }
            if (int.TryParse(r.Message.Value, out var v)) values.Add(v);
            deadline = DateTime.UtcNow.AddSeconds(5);
        }
        consumer.Close();

        var distinct = values.Distinct().Count();
        var duplicates = values.Count - distinct;
        var maxSoFar = -1; var outOfOrder = 0; int? firstBackStep = null;
        for (var i = 0; i < values.Count; i++)
        {
            if (values[i] < maxSoFar) { outOfOrder++; firstBackStep ??= i; }
            maxSoFar = Math.Max(maxSoFar, values[i]);
        }
        var preview = string.Join(",", values.Take(12)) + (values.Count > 12 ? ",..." : "");
        var around = firstBackStep is int b ? string.Join(",", values.Skip(Math.Max(0, b - 3)).Take(7)) : "-";
        output.WriteLine($"Idempotence {idempotent}: all {Count} ProduceAsync calls finished {doneAfter:0.0} s after the freeze began; persisted {persisted}, failed {failed}; reported offsets increasing: {reportedInOrder}");
        output.WriteLine($"Idempotence {idempotent}: partition holds {values.Count} messages, {distinct} distinct, {duplicates} duplicates; messages that came after a higher number: {outOfOrder}; first step back at position {(firstBackStep?.ToString() ?? "-")} ({around}); starts {preview}");

        Assert.Equal(Count, distinct);                       // nothing lost
        if (idempotent)
        {
            Assert.Equal(0, duplicates);
            Assert.Equal(0, outOfOrder);
        }
        else
        {
            Assert.True(duplicates > 0, "without idempotence the retry wrote duplicates in every local run (2 of 50)");
            Assert.Equal(Count, persisted);                   // ...while every ProduceAsync reported a single success
        }
    }
}
