using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// KeyedParallelConsumer on a real broker: per-key order, offsets that never pass an unfinished message,
/// and a rebalance in the middle of the work.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class KeyedParallelConsumerTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task Keys_run_in_parallel_but_each_key_stays_in_order()
    {
        const int keys = 100, perKey = 10;
        var topic = await CreateTopicAsync(partitions: 1);  // one partition: a plain consumer would be strictly serial
        await ProduceAsync(topic, keys, perKey);

        var serial = await DrainAsync(topic, maxInFlight: 1, keys * perKey);
        var parallel = await DrainAsync(topic, maxInFlight: 64, keys * perKey);
        output.WriteLine($"1,000 messages, 5 ms handler, 1 partition: maxInFlight=1 {serial.Elapsed.TotalSeconds:F2} s, maxInFlight=64 {parallel.Elapsed.TotalSeconds:F2} s");

        foreach (var run in new[] { serial, parallel })
        {
            Assert.Equal(0, run.SameKeyOverlaps);
            foreach (var (key, seqs) in run.ByKey) Assert.Equal(Enumerable.Range(0, perKey), seqs);
        }
        Assert.True(parallel.Elapsed * 5 < serial.Elapsed, "parallel should be at least 5x faster than serial");
    }

    [Fact]
    public async Task The_committed_offset_never_passes_a_message_that_is_still_running()
    {
        var topic = await CreateTopicAsync(partitions: 1);
        await ProduceAsync(topic, keys: 100, perKey: 1); // offsets 0..99, each its own key
        var group = $"g-{Guid.NewGuid():N}";
        var stuck = new TaskCompletionSource();
        var done = 0;

        // First instance: offset 10 hangs (a slow downstream call); everything else completes.
        using (var cts = new CancellationTokenSource())
        {
            var first = new KeyedParallelConsumer(Config(group), topic, async (r, ct) =>
            {
                if (r.Offset.Value == 10) await stuck.Task.WaitAsync(ct);
                Interlocked.Increment(ref done);
            }, maxInFlight: 200, drainTimeout: TimeSpan.FromSeconds(1), commitInterval: TimeSpan.FromMilliseconds(200));
            var run = first.RunAsync(cts.Token);
            await WaitUntilAsync(() => Volatile.Read(ref done) == 99);
            await Task.Delay(500);         // let a periodic commit happen with 10 still in flight
            await cts.CancelAsync();       // the instance stops (a deploy, a crash) while 10 is unfinished
            await run;
        }

        Assert.Equal(10, CommittedOffset(group, topic));

        // Second instance: starts at 10, so 10 is processed after all, and 11..99 come again (duplicates, not loss).
        var seen = new ConcurrentBag<long>();
        using (var cts = new CancellationTokenSource())
        {
            var second = new KeyedParallelConsumer(Config(group), topic, (r, _) => { seen.Add(r.Offset.Value); return Task.CompletedTask; });
            var run = second.RunAsync(cts.Token);
            await WaitUntilAsync(() => seen.Count >= 90);
            await cts.CancelAsync();
            await run;
        }
        Assert.Equal(Enumerable.Range(10, 90).Select(i => (long)i), seen.Order());
    }

    [Fact]
    public async Task A_rebalance_in_the_middle_keeps_every_key_in_order_and_loses_nothing()
    {
        const int keys = 150, perKey = 10;
        var topic = await CreateTopicAsync(partitions: 3);
        await ProduceAsync(topic, keys, fromSeq: 0, toSeq: 6);   // 900 messages now, 600 once B has joined
        var group = $"g-{Guid.NewGuid():N}";

        var log = new ConcurrentQueue<(string Key, int Seq, string Instance)>();
        var running = new ConcurrentDictionary<string, byte>();
        var overlaps = 0;
        Func<ConsumeResult<string, string>, CancellationToken, Task> Handle(string instance) => async (r, ct) =>
        {
            if (!running.TryAdd(r.Message.Key, 0)) Interlocked.Increment(ref overlaps); // same key on two instances at once
            await Task.Delay(20, ct);
            log.Enqueue((r.Message.Key, int.Parse(r.Message.Value), instance));
            running.TryRemove(r.Message.Key, out _);
        };

        using var cts = new CancellationTokenSource();
        var a = new KeyedParallelConsumer(Config(group), topic, Handle("A"), maxInFlight: 4).RunAsync(cts.Token); // ~200 msg/s: the work lasts several seconds
        await WaitUntilAsync(() => log.Count >= 300);
        var bAssigned = new TaskCompletionSource();
        var b = new KeyedParallelConsumer(Config(group), topic, Handle("B"), maxInFlight: 4,
            onAssigned: parts => { if (parts.Count > 0) bAssigned.TrySetResult(); }).RunAsync(cts.Token); // triggers a rebalance
        await bAssigned.Task.WaitAsync(TimeSpan.FromSeconds(60));
        await ProduceAsync(topic, keys, fromSeq: 6, toSeq: perKey); // B owns partitions now, so it must get work however slow the join was
        await WaitUntilAsync(() => log.Select(e => (e.Key, e.Seq)).Distinct().Count() == keys * perKey, TimeSpan.FromSeconds(90));
        await cts.CancelAsync();
        await Task.WhenAll(a, b);

        Assert.Equal(0, overlaps);
        var handledByA = log.Count(e => e.Instance == "A");
        var handledByB = log.Count(e => e.Instance == "B");
        Assert.True(handledByA > 300 && handledByB > 0, $"the rebalance must happen mid-work (A {handledByA}, B {handledByB})");
        foreach (var group1 in log.GroupBy(e => e.Key))
        {
            // Redelivery after the rebalance may repeat a tail of a key's messages, but never goes back past them:
            // the first time each message is seen, it is seen in order.
            var firstSeen = group1.Select(e => e.Seq).Distinct().ToList();
            Assert.Equal(Enumerable.Range(0, perKey), firstSeen);
        }
        output.WriteLine($"A {handledByA}, B {handledByB}: {log.Count} handled for {keys * perKey} messages ({log.Count - keys * perKey} redelivered after the rebalance)");
    }

    // --- helpers -------------------------------------------------------------------------------

    private ConsumerConfig Config(string group) => new()
    {
        BootstrapServers = infra.KafkaBootstrapServers,
        GroupId = group,
        AutoOffsetReset = AutoOffsetReset.Earliest,
    };

    private sealed record Run(TimeSpan Elapsed, Dictionary<string, List<int>> ByKey, int SameKeyOverlaps);

    private async Task<Run> DrainAsync(string topic, int maxInFlight, int expected)
    {
        var byKey = new ConcurrentDictionary<string, List<int>>();
        var running = new ConcurrentDictionary<string, byte>();
        var overlaps = 0;
        var count = 0;
        using var cts = new CancellationTokenSource();
        var consumer = new KeyedParallelConsumer(Config($"g-{Guid.NewGuid():N}"), topic, async (r, ct) =>
        {
            if (!running.TryAdd(r.Message.Key, 0)) Interlocked.Increment(ref overlaps);
            await Task.Delay(5, ct); // a database write or HTTP call
            var list = byKey.GetOrAdd(r.Message.Key, _ => []);
            lock (list) list.Add(int.Parse(r.Message.Value));
            running.TryRemove(r.Message.Key, out _);
            Interlocked.Increment(ref count);
        }, maxInFlight);

        var clock = Stopwatch.StartNew();
        var run = consumer.RunAsync(cts.Token);
        await WaitUntilAsync(() => Volatile.Read(ref count) >= expected, TimeSpan.FromSeconds(60));
        clock.Stop();
        await cts.CancelAsync();
        await run;
        return new Run(clock.Elapsed, byKey.ToDictionary(kv => kv.Key, kv => kv.Value), overlaps);
    }

    private async Task<string> CreateTopicAsync(int partitions)
    {
        var topic = $"keyed-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return topic;
    }

    /// <summary>Message i of key k has value i; keys are interleaved, as many orders are in one partition.</summary>
    private Task ProduceAsync(string topic, int keys, int perKey) => ProduceAsync(topic, keys, 0, perKey);

    private async Task ProduceAsync(string topic, int keys, int fromSeq, int toSeq)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers, EnableIdempotence = true }).Build();
        for (var seq = fromSeq; seq < toSeq; seq++)
            for (var k = 0; k < keys; k++)
                producer.Produce(topic, new Message<string, string> { Key = $"order-{k}", Value = seq.ToString() });
        producer.Flush(TimeSpan.FromSeconds(30));
        await Task.CompletedTask;
    }

    private long CommittedOffset(string group, string topic)
    {
        using var c = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = infra.KafkaBootstrapServers, GroupId = group }).Build();
        return c.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(10))[0].Offset.Value;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in time");
            await Task.Delay(50);
        }
    }
}
