using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// A handler that takes longer than max.poll.interval.ms, on a real broker. The consumer stops calling Consume while it
/// works, librdkafka declares it failed and leaves the group, and the partition goes to another member, which receives
/// the same message while the first handler is still running.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class MaxPollIntervalTests(Infrastructure infra, ITestOutputHelper output)
{
    const int PollIntervalMs = 6000;
    const int SlowHandlerMs = 12000;

    [Fact]
    public async Task A_slow_handler_loses_its_partition_and_the_message_is_processed_twice()
    {
        var topic = await CreateTopicAsync();
        var group = $"g-{Guid.NewGuid():N}";
        var clock = Stopwatch.StartNew();
        var log = new ConcurrentQueue<string>();
        void Log(string line) => log.Enqueue($"{clock.Elapsed.TotalSeconds,5:F1}s {line}");
        var deliveries = new ConcurrentQueue<(string Member, string Key, double At)>();
        var commitErrors = new ConcurrentQueue<string>();
        var consumeErrors = new ConcurrentQueue<string>();
        var assigned = new ConcurrentDictionary<string, int>();
        var slowStarted = 0;
        using var stop = new CancellationTokenSource();

        // Two members of one group running the same at-least-once loop: consume, handle, commit.
        // The first delivery of order-1 is slow (longer than max.poll.interval.ms); everything else is instant.
        Task Member(string name) => Task.Run(() =>
        {
            using var consumer = new ConsumerBuilder<string, string>(Config(group))
                .SetPartitionsAssignedHandler((_, ps) => { assigned[name] = ps.Count; Log($"{name} assigned [{string.Join(",", ps.Select(p => p.Partition.Value))}]"); })
                .SetPartitionsRevokedHandler((_, ps) => Log($"{name} revoked [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
                .SetPartitionsLostHandler((_, ps) => Log($"{name} lost [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
                .Build();
            consumer.Subscribe(topic);
            while (!stop.IsCancellationRequested)
            {
                ConsumeResult<string, string>? r;
                try { r = consumer.Consume(TimeSpan.FromMilliseconds(200)); }
                catch (ConsumeException ex) { consumeErrors.Enqueue(ex.Error.Code.ToString()); Log($"{name} Consume: {ex.Error.Code}"); continue; }
                if (r is null) continue;
                deliveries.Enqueue((name, r.Message.Key, clock.Elapsed.TotalSeconds));
                Log($"{name} got {r.Message.Key}");
                if (r.Message.Key == "order-1" && Interlocked.Exchange(ref slowStarted, 1) == 0)
                {
                    Thread.Sleep(SlowHandlerMs);   // the slow handler, on the consumer thread as usual
                    Log($"{name} finished the slow handler");
                }
                try { consumer.Commit(r); }
                catch (KafkaException ex) { commitErrors.Enqueue(ex.Error.Code.ToString()); Log($"{name} commit {r.Message.Key}: {ex.Error.Code}"); }
            }
            consumer.Close();
        });

        var members = new[] { Member("X"), Member("Y") };
        await WaitUntilAsync(() => assigned.Count == 2);     // both joined, the group is stable
        await Task.Delay(1000);
        Log("producing 5 messages");
        await ProduceAsync(topic, 5);
        await Task.Delay(SlowHandlerMs + 6000);
        stop.Cancel();
        await Task.WhenAll(members);

        foreach (var line in log) output.WriteLine(line);
        var firstDeliveries = deliveries.Where(d => d.Key == "order-1").ToList();
        Assert.Equal(2, firstDeliveries.Count);                                     // processed twice
        Assert.NotEqual(firstDeliveries[0].Member, firstDeliveries[1].Member);      // by both members
        var gap = firstDeliveries[1].At - firstDeliveries[0].At;
        output.WriteLine($"second delivery of order-1 after {gap:F1} s, while the first handler ran for {SlowHandlerMs / 1000} s");
        Assert.True(gap < SlowHandlerMs / 1000.0);                                  // while the first handler was still running
        Assert.Contains("UnknownMemberId", commitErrors);                          // the slow member's commit is rejected
        Assert.Contains("Local_MaxPollExceeded", consumeErrors);                    // and its next Consume says why
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Pausing_and_polling_while_the_handler_runs_keeps_the_partition(bool pauseWholeAssignment)
    {
        var topic = await CreateTopicAsync(4);   // each member owns two partitions
        var group = $"g-{Guid.NewGuid():N}";
        var clock = Stopwatch.StartNew();
        var log = new ConcurrentQueue<string>();
        void Log(string line) => log.Enqueue($"{clock.Elapsed.TotalSeconds,5:F1}s {line}");
        var deliveries = new ConcurrentQueue<(string Member, string Key)>();
        var errors = new ConcurrentQueue<string>();
        var assigned = new ConcurrentDictionary<string, int>();
        var leakedKeys = new ConcurrentQueue<string>();
        var slowStarted = 0;
        using var stop = new CancellationTokenSource();

        // Same loop, but the handler runs on a worker task. If it is not done within a second, the consumer pauses the
        // partition and keeps calling Consume (which returns nothing while paused) until it is, then resumes and commits.
        Task Member(string name) => Task.Run(() =>
        {
            using var consumer = new ConsumerBuilder<string, string>(Config(group))
                .SetPartitionsAssignedHandler((_, ps) => { assigned[name] = ps.Count; Log($"{name} assigned [{string.Join(",", ps.Select(p => p.Partition.Value))}]"); })
                .SetPartitionsRevokedHandler((_, ps) => Log($"{name} revoked [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
                .Build();
            consumer.Subscribe(topic);
            while (!stop.IsCancellationRequested)
            {
                ConsumeResult<string, string>? r;
                try { r = consumer.Consume(TimeSpan.FromMilliseconds(200)); }
                catch (ConsumeException ex) { errors.Enqueue(ex.Error.Code.ToString()); Log($"{name} Consume: {ex.Error.Code}"); continue; }
                if (r is null) continue;
                deliveries.Enqueue((name, r.Message.Key));
                Log($"{name} got {r.Message.Key}");
                var slow = r.Message.Key == "order-1" && Interlocked.Exchange(ref slowStarted, 1) == 0;
                var handler = Task.Run(() => Thread.Sleep(slow ? SlowHandlerMs : 0));
                if (!handler.Wait(TimeSpan.FromSeconds(1)))          // fast handlers never pause: pausing costs a refetch
                {
                    var paused = pauseWholeAssignment ? consumer.Assignment : [r.TopicPartition];
                    consumer.Pause(paused);
                    while (!handler.IsCompleted)
                    {
                        var leaked = consumer.Consume(TimeSpan.FromMilliseconds(200)); // keeps the member alive
                        if (leaked is not null) { leakedKeys.Enqueue(leaked.Message.Key); Log($"{name} consumed {leaked.Message.Key} while paused, dropped"); }
                    }
                    consumer.Resume(paused);
                }
                if (slow) Log($"{name} finished the slow handler");
                try { consumer.Commit(r); }
                catch (KafkaException ex) { errors.Enqueue(ex.Error.Code.ToString()); Log($"{name} commit {r.Message.Key}: {ex.Error.Code}"); }
            }
            consumer.Close();
        });

        var members = new[] { Member("X"), Member("Y") };
        await WaitUntilAsync(() => assigned.Count == 2);
        await Task.Delay(1000);
        Log("producing 20 messages");
        await ProduceAsync(topic, 20);
        await Task.Delay(SlowHandlerMs + 6000);
        stop.Cancel();
        await Task.WhenAll(members);

        foreach (var line in log) output.WriteLine(line);
        var processed = deliveries.Select(d => d.Key).Except(leakedKeys).Distinct().Count();
        output.WriteLine($"pause {(pauseWholeAssignment ? "whole assignment" : "one partition")}: {deliveries.Count} deliveries, {leakedKeys.Count} consumed while paused and never handled, {processed} of 20 handled, errors: {errors.Count}");
        Assert.Single(deliveries, d => d.Key == "order-1");   // processed once, no rebalance either way
        Assert.Empty(errors);                                 // no lost membership, no rejected commit
        if (pauseWholeAssignment)
        {
            Assert.Empty(leakedKeys);
            Assert.Equal(20, processed);                      // every message handled exactly once
            Assert.Equal(20, deliveries.Count);
        }
        else
            Assert.NotEmpty(leakedKeys);                      // the other partition kept delivering, and the loop dropped them
    }

    static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException();
            await Task.Delay(50);
        }
    }

    ConsumerConfig Config(string group) => new()
    {
        BootstrapServers = infra.KafkaBootstrapServers,
        GroupId = group,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false,
        MaxPollIntervalMs = PollIntervalMs,
        SessionTimeoutMs = PollIntervalMs,
    };

    async Task ProduceAsync(string topic, int count)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        for (var i = 1; i <= count; i++)
            await producer.ProduceAsync(topic, new Message<string, string> { Key = $"order-{i}", Value = "x" });
    }

    async Task<string> CreateTopicAsync(int partitions = 1)
    {
        var topic = $"maxpoll-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return topic;
    }
}
