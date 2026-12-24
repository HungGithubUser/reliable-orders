using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Orders.Api.Messaging;
using Testcontainers.Kafka;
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

    [Fact]
    public async Task Stopping_starts_no_later_message_of_a_key_whose_earlier_message_was_cancelled()
    {
        var topic = await CreateTopicAsync(partitions: 1);
        await ProduceAsync(topic, keys: 2, perKey: 5);
        var group = $"g-{Guid.NewGuid():N}";
        var started = new ConcurrentQueue<(string Key, int Seq)>();

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(Config(group), topic, async (r, ct) =>
        {
            started.Enqueue((r.Message.Key, int.Parse(r.Message.Value)));
            if (r.Message is { Key: "order-0", Value: "0" }) await Task.Delay(Timeout.Infinite, ct);
        }).RunAsync(cts.Token);
        await WaitUntilAsync(() => started.Contains(("order-1", 4))); // the last message in the partition: all of order-0 is queued
        await cts.CancelAsync();
        await run;

        var order0 = started.Where(m => m.Key == "order-0").Select(m => m.Seq).ToList();
        output.WriteLine($"stopped while order-0 message 0 was running: order-0 messages started: {string.Join(", ", order0)}");
        Assert.Equal([0], order0);
        Assert.Equal(0, CommittedOffset(group, topic)); // the next instance gets all of them, in order
    }

    [Fact]
    public async Task Stopping_waits_one_drain_timeout_for_a_handler_that_ignores_cancellation()
    {
        var topic = await CreateTopicAsync(partitions: 1);
        await ProduceAsync(topic, keys: 1, perKey: 1);
        var group = $"g-{Guid.NewGuid():N}";
        var started = new TaskCompletionSource();
        var release = new TaskCompletionSource();

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(Config(group), topic, async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
        }, drainTimeout: TimeSpan.FromSeconds(4)).RunAsync(cts.Token);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(60));
        var clock = Stopwatch.StartNew();
        await cts.CancelAsync();
        await run;
        clock.Stop();
        release.SetResult();

        output.WriteLine($"stopped after {clock.Elapsed.TotalSeconds:F1} s with a drain timeout of 4 s");
        Assert.InRange(clock.Elapsed.TotalSeconds, 3.5, 7);
        Assert.True(CommittedOffset(group, topic) <= 0); // the unfinished message is not committed
    }

    /// <summary>A rolling deploy: the new instance joins while the old one finishes its last messages.</summary>
    [Fact]
    public async Task Messages_finished_during_a_stop_are_not_repeated_when_another_instance_joins()
    {
        const int keys = 40;
        var topic = await CreateTopicAsync(partitions: 2);
        await ProduceAsync(topic, keys, perKey: 1);
        var group = $"g-{Guid.NewGuid():N}";
        int started = 0, finished = 0;
        var seenByB = new ConcurrentBag<string>();
        using var stopA = new CancellationTokenSource();
        using var stopB = new CancellationTokenSource();

        var a = new KeyedParallelConsumer(Config(group), topic, async (_, _) =>
        {
            Interlocked.Increment(ref started);
            await Task.Delay(TimeSpan.FromSeconds(8)); // finishes its work, whatever the token says
            Interlocked.Increment(ref finished);
        }).RunAsync(stopA.Token);
        await WaitUntilAsync(() => Volatile.Read(ref started) == keys);

        await stopA.CancelAsync();
        await Task.Delay(500);
        var b = new KeyedParallelConsumer(Config(group), topic, (r, _) => { seenByB.Add($"{r.Message.Key}/{r.Message.Value}"); return Task.CompletedTask; })
            .RunAsync(stopB.Token);
        await a.WaitAsync(TimeSpan.FromSeconds(60));
        Assert.Equal(keys, finished);

        await ProduceAsync(topic, keys, fromSeq: 1, toSeq: 2);
        await WaitUntilAsync(() => seenByB.Count(m => m.EndsWith("/1")) >= keys, TimeSpan.FromSeconds(60));
        await stopB.CancelAsync();
        await b;

        output.WriteLine($"{seenByB.Count(m => m.EndsWith("/0"))} of {keys} finished messages were handled again");
        Assert.DoesNotContain(seenByB, m => m.EndsWith("/0"));
        Assert.Equal(keys, seenByB.Count);
    }

    [Fact]
    public async Task Offsets_that_finish_during_a_stop_are_committed_before_the_stop_ends()
    {
        var topic = await CreateTopicAsync(partitions: 1);
        await ProduceAsync(topic, keys: 10, perKey: 1);
        var group = $"g-{Guid.NewGuid():N}";
        var started = 0;
        var finish = new TaskCompletionSource();
        var hang = new TaskCompletionSource();
        using var stop = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(Config(group), topic, async (r, _) =>
        {
            Interlocked.Increment(ref started);
            await (r.Offset.Value == 9 ? hang.Task : finish.Task);
        }, drainTimeout: TimeSpan.FromSeconds(20)).RunAsync(stop.Token);
        await WaitUntilAsync(() => Volatile.Read(ref started) == 10);

        await stop.CancelAsync();
        finish.SetResult();
        await WaitUntilAsync(() => CommittedOffset(group, topic) == 9, TimeSpan.FromSeconds(15));
        Assert.False(run.IsCompleted); // a process killed now repeats only the message that hangs

        hang.SetResult();
        await run.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(10, CommittedOffset(group, topic));
    }

    [Fact]
    public async Task Stopping_waits_one_drain_timeout_also_when_another_instance_joins()
    {
        var topic = await CreateTopicAsync(partitions: 2);
        await ProduceAsync(topic, keys: 10, perKey: 1);
        var group = $"g-{Guid.NewGuid():N}";
        var started = 0;
        var release = new TaskCompletionSource();
        using var stopA = new CancellationTokenSource();
        using var stopB = new CancellationTokenSource();

        var a = new KeyedParallelConsumer(Config(group), topic, async (_, _) =>
        {
            Interlocked.Increment(ref started);
            await release.Task; // hangs, and ignores the token
        }, drainTimeout: TimeSpan.FromSeconds(12)).RunAsync(stopA.Token);
        await WaitUntilAsync(() => Volatile.Read(ref started) == 10);

        var clock = Stopwatch.StartNew();
        await stopA.CancelAsync();
        await Task.Delay(TimeSpan.FromSeconds(5));
        var b = new KeyedParallelConsumer(Config(group), topic, (_, _) => Task.CompletedTask).RunAsync(stopB.Token);
        await a.WaitAsync(TimeSpan.FromSeconds(60));
        output.WriteLine($"stopped after {clock.Elapsed.TotalSeconds:F1} s with a drain timeout of 12 s");
        Assert.InRange(clock.Elapsed.TotalSeconds, 11.5, 15);

        release.SetResult();
        await stopB.CancelAsync();
        await b;
    }

    [Fact]
    public async Task After_a_drain_timeout_no_queued_message_starts_while_the_new_owner_runs_its_key()
    {
        const int keys = 10, perKey = 30;
        var topic = await CreateTopicAsync(partitions: 2);
        await ProduceAsync(topic, keys, perKey);  // 1 s each, so 30 s of queued work per key when B joins
        var group = $"g-{Guid.NewGuid():N}";
        var started = new ConcurrentQueue<(string Instance, string Key, int Seq)>();
        Func<ConsumeResult<string, string>, CancellationToken, Task> Handle(string instance) => async (r, ct) =>
        {
            started.Enqueue((instance, r.Message.Key, int.Parse(r.Message.Value)));
            await Task.Delay(1000, ct);
        };
        Task Start(string instance, CancellationToken ct) => new KeyedParallelConsumer(Config(group), topic, Handle(instance),
            maxInFlight: 2 * keys * perKey, drainTimeout: TimeSpan.FromMilliseconds(200)).RunAsync(ct);

        using var cts = new CancellationTokenSource();
        var a = Start("A", cts.Token);
        await WaitUntilAsync(() => started.Count >= 2 * keys);
        var b = Start("B", cts.Token);            // takes one of the two partitions
        await WaitUntilAsync(() => started.Any(m => m.Instance == "B"));
        await Task.Delay(4000);
        await cts.CancelAsync();
        await Task.WhenAll(a, b);

        var log = started.ToList();
        var movedKeys = log.Where(m => m.Instance == "B").Select(m => m.Key).Distinct().ToList();
        var late = movedKeys.Sum(key => log.SkipWhile(m => m != log.First(x => x.Instance == "B" && x.Key == key)).Count(m => m.Instance == "A" && m.Key == key));
        output.WriteLine($"{movedKeys.Count} keys moved to B; A started {late} more messages of those keys after B had started them");
        Assert.Equal(0, late);
    }

    /// <summary>The broker freezes for longer than session.timeout.ms: the client gives its partitions up as lost. When the broker works
    /// again, the consumer gets them back and reads on, also if they were paused when they were lost.</summary>
    [Theory]
    [InlineData(64, 1)]  // free slots: the consumer thread is waiting for messages
    [InlineData(4, 15)]  // no free slot, the normal state with a backlog; the running handler ends after the partitions are lost
    public async Task After_the_partitions_are_lost_no_queued_message_starts(int maxInFlight, int handlerSeconds)
    {
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build(); // its own broker, so freezing it cannot disturb other tests
        await kafka.StartAsync();
        const string topic = "keyed-lost";
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = kafka.GetBootstrapAddress() }).Build())
            for (var seq = 0; seq < 40; seq++)
                await producer.ProduceAsync(topic, new Message<string, string> { Key = "order-0", Value = seq.ToString() });

        var config = Config("lost");
        config.BootstrapServers = kafka.GetBootstrapAddress();
        config.SessionTimeoutMs = 6000;
        var started = 0;
        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, async (_, ct) =>
        {
            Interlocked.Increment(ref started);
            await Task.Delay(TimeSpan.FromSeconds(handlerSeconds), ct);
        }, maxInFlight).RunAsync(cts.Token); // the default commit interval: commits fall due while the broker is frozen
        await WaitUntilAsync(() => Volatile.Read(ref started) >= (handlerSeconds == 1 ? 3 : 1));   // at least 40 s of work is queued

        await kafka.PauseAsync();
        int atLoss, later;
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(12));
            atLoss = Volatile.Read(ref started);
            await Task.Delay(TimeSpan.FromSeconds(6));
            later = Volatile.Read(ref started);
        }
        finally
        {
            await kafka.UnpauseAsync();
        }
        output.WriteLine($"messages started: {atLoss} after 12 s without the broker, {later} after 18 s");
        Assert.Equal(atLoss, later);
        await WaitUntilAsync(() => Volatile.Read(ref started) > later, TimeSpan.FromSeconds(60), () => "No message started after the broker came back");
        await cts.CancelAsync();
        await run;
    }

    /// <summary>All slots are busy for longer than max.poll.interval.ms. The consumer keeps polling, so it keeps its partitions.</summary>
    [Fact]
    public async Task Handlers_slower_than_max_poll_interval_do_not_cost_the_partitions()
    {
        var topic = await CreateTopicAsync(partitions: 1);
        await ProduceAsync(topic, keys: 2, perKey: 5);
        var config = Config($"g-{Guid.NewGuid():N}");
        config.MaxPollIntervalMs = config.SessionTimeoutMs = 6000;
        var started = new ConcurrentQueue<(string Key, int Seq)>();

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, async (r, ct) =>
        {
            started.Enqueue((r.Message.Key, int.Parse(r.Message.Value)));
            if (r.Message.Value == "0") await Task.Delay(12_000, ct);
        }, maxInFlight: 2).RunAsync(cts.Token); // both keys' first messages take both slots

        await WaitUntilAsync(() => started.Count >= 10 || run.IsCompleted, TimeSpan.FromSeconds(60));
        Assert.False(run.IsCompleted, $"The consumer stopped: {run.Exception?.InnerException?.Message}");
        await cts.CancelAsync();
        await run;
        foreach (var key in started.GroupBy(m => m.Key)) Assert.Equal([0, 1, 2, 3, 4], key.Select(m => m.Seq)); // each once, in order
    }

    /// <summary>With a backlog the slots are full all the time. That alone must not pause the partitions: each pause drops what the
    /// client has fetched ahead, and fetching it again costs more time than the handlers take.</summary>
    [Fact]
    public async Task A_backlog_with_a_200_ms_handler_runs_at_nearly_the_full_rate()
    {
        const int messages = 1280, maxInFlight = 64;
        var topic = await CreateTopicAsync(partitions: 1);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build())
        {
            var value = new string('x', 1000);
            for (var i = 0; i < 30_000; i++) // 30 MB, more than the client may fetch ahead
                producer.Produce(topic, new Message<string, string> { Key = $"order-{i}", Value = value });
            producer.Flush(TimeSpan.FromSeconds(30));
        }
        var config = Config($"g-{Guid.NewGuid():N}");
        config.QueuedMaxMessagesKbytes = 16 * 1024; // the default is 64 MB; less keeps the backlog in this test small
        var handled = 0;
        var clock = new Stopwatch();

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, async (_, ct) =>
        {
            lock (clock) clock.Start(); // the first message: joining the group does not count
            await Task.Delay(200, ct);
            Interlocked.Increment(ref handled);
        }, maxInFlight).RunAsync(cts.Token);
        await WaitUntilAsync(() => Volatile.Read(ref handled) >= messages, TimeSpan.FromSeconds(90));
        clock.Stop();
        await cts.CancelAsync();
        await run;

        var ideal = TimeSpan.FromMilliseconds(200.0 * messages / maxInFlight);
        output.WriteLine($"{messages} messages, {maxInFlight} slots, 200 ms each: {clock.Elapsed.TotalSeconds:F1} s, ideal {ideal.TotalSeconds:F1} s");
        Assert.True(clock.Elapsed < 2.5 * ideal, $"{clock.Elapsed.TotalSeconds:F1} s, and {ideal.TotalSeconds:F1} s would be ideal");
    }

    [Fact]
    public async Task With_all_slots_busy_it_starts_no_extra_message_and_loses_none()
    {
        const int maxInFlight = 2;
        var topic = await CreateTopicAsync(partitions: 2);
        await ProduceAsync(topic, keys: 6, perKey: 3);
        var group = $"g-{Guid.NewGuid():N}";
        var handled = new ConcurrentQueue<(string Key, int Seq)>();
        int running = 0, most = 0;

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(Config(group), topic, async (r, ct) =>
        {
            var now = Interlocked.Increment(ref running);
            lock (handled) most = Math.Max(most, now);
            await Task.Delay(400, ct); // longer than pauseAfter below, so the consumer pauses its partitions each time
            Interlocked.Decrement(ref running);
            handled.Enqueue((r.Message.Key, int.Parse(r.Message.Value)));
        }, maxInFlight, pauseAfter: TimeSpan.FromMilliseconds(100)).RunAsync(cts.Token);
        await WaitUntilAsync(() => handled.Count >= 18, TimeSpan.FromSeconds(60));
        await Task.Delay(500); // a message handled twice would show up now
        await cts.CancelAsync();
        await run;

        Assert.Equal(maxInFlight, most);
        Assert.Equal(18, handled.Count);
        foreach (var key in handled.GroupBy(m => m.Key)) Assert.Equal([0, 1, 2], key.Select(m => m.Seq));
        Assert.Equal(18, Math.Max(0, CommittedOffset(group, topic, partition: 0)) + Math.Max(0, CommittedOffset(group, topic, partition: 1)));
    }

    /// <summary>The client keeps a partition paused after a rebalance has taken it away. When it comes back, it must be read again.</summary>
    [Theory]
    [InlineData(PartitionAssignmentStrategy.Range)]
    [InlineData(PartitionAssignmentStrategy.CooperativeSticky)]
    public async Task A_partition_that_was_paused_when_it_moved_away_is_read_again_when_it_comes_back(PartitionAssignmentStrategy strategy)
    {
        const int partitions = 2, keys = 20;
        var topic = await CreateTopicAsync(partitions);
        await ProduceAsync(topic, keys, perKey: 1);
        var config = Config($"g-{Guid.NewGuid():N}");
        config.PartitionAssignmentStrategy = strategy;
        var otherOwnsOne = new TaskCompletionSource();
        var started = 0;
        var handled = new ConcurrentDictionary<string, byte>();

        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, async (r, ct) =>
        {
            Interlocked.Increment(ref started);
            await otherOwnsOne.Task.WaitAsync(ct); // slow until the other consumer has joined, so both slots stay busy through the rebalance
            handled.TryAdd(r.Message.Key, 0);
        }, maxInFlight: 2, drainTimeout: TimeSpan.FromSeconds(1), pauseAfter: TimeSpan.FromMilliseconds(100)).RunAsync(cts.Token);
        await WaitUntilAsync(() => Volatile.Read(ref started) == 2);
        await Task.Delay(1000); // now both partitions are paused

        using (var otherCts = new CancellationTokenSource())
        {
            var other = new KeyedParallelConsumer(config, topic, (_, ct) => Task.Delay(Timeout.Infinite, ct), // finishes nothing, so commits nothing
                onAssigned: parts => { if (parts.Count > 0) otherOwnsOne.TrySetResult(); }).RunAsync(otherCts.Token);
            await otherOwnsOne.Task.WaitAsync(TimeSpan.FromSeconds(60));
            await Task.Delay(2000); // the first consumer has free slots again and resumes the partition that it still has
            await otherCts.CancelAsync();
            await other;
        }

        await WaitUntilAsync(() => handled.Count == keys || run.IsCompleted, TimeSpan.FromSeconds(30), () => $"{handled.Count} of {keys} messages handled");
        Assert.False(run.IsCompleted, $"The consumer stopped: {run.Exception?.InnerException?.Message}");
        await cts.CancelAsync();
        await run;
    }

    /// <summary>
    /// The broker refuses offset commits for a while: the offsets topic accepts no message of more than one byte. (librdkafka
    /// retries errors such as "coordinator not available" itself; this one it returns at once.) The last offset is committed later, although no message comes after it.
    /// </summary>
    [Fact]
    public async Task A_failed_periodic_commit_is_retried_and_does_not_stop_the_consumer()
    {
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build(); // its own broker, so refusing commits cannot disturb other tests
        await kafka.StartAsync();
        const string topic = "keyed-commit";
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = kafka.GetBootstrapAddress() }).Build())
            for (var seq = 0; seq < 10; seq++)
                await producer.ProduceAsync(topic, new Message<string, string> { Key = "order-0", Value = seq.ToString() });

        var config = Config("commit");
        config.BootstrapServers = kafka.GetBootstrapAddress();
        var log = new CountingLogger();
        var lastStarted = new TaskCompletionSource();
        var finishLast = new TaskCompletionSource();
        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, async (r, ct) =>
        {
            if (r.Offset.Value != 9) return;
            lastStarted.TrySetResult();
            await finishLast.Task.WaitAsync(ct);
        }, commitInterval: TimeSpan.FromMilliseconds(200), log: log).RunAsync(cts.Token);
        await lastStarted.Task.WaitAsync(TimeSpan.FromSeconds(60));
        await WaitUntilAsync(() => CommittedOffset("commit", topic, kafka.GetBootstrapAddress()) == 9);

        await SetMaxMessageBytesAsync(1);
        finishLast.SetResult();
        await WaitUntilAsync(() => log.Warnings > 0 || run.IsCompleted);
        await SetMaxMessageBytesAsync(1_048_588); // the default

        output.WriteLine($"commit failures logged: {log.Warnings}, consumer {(run.IsCompleted ? "stopped: " + run.Exception?.InnerException?.Message : "still running")}");
        Assert.False(run.IsCompleted);
        await WaitUntilAsync(() => CommittedOffset("commit", topic, kafka.GetBootstrapAddress()) == 10);
        await cts.CancelAsync();
        await run;

        async Task SetMaxMessageBytesAsync(int bytes)
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.GetBootstrapAddress() }).Build();
            await admin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
            {
                [new ConfigResource { Type = ResourceType.Topic, Name = "__consumer_offsets" }] =
                    [new ConfigEntry { Name = "max.message.bytes", Value = bytes.ToString(), IncrementalOperation = AlterConfigOpType.Set }],
            });
        }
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

    private long CommittedOffset(string group, string topic, string? bootstrapServers = null, int partition = 0)
    {
        using var c = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = bootstrapServers ?? infra.KafkaBootstrapServers, GroupId = group }).Build();
        return c.Committed([new TopicPartition(topic, partition)], TimeSpan.FromSeconds(10))[0].Offset.Value;
    }

    private sealed class CountingLogger : ILogger<KeyedParallelConsumer>
    {
        private int _warnings;
        public int Warnings => Volatile.Read(ref _warnings);
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning) Interlocked.Increment(ref _warnings);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null, Func<string>? state = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Condition not met in time. {state?.Invoke()}");
            await Task.Delay(50);
        }
    }
}
