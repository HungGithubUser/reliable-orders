using Confluent.Kafka;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace KafkaConsumerRetry.Tests;

public sealed class KafkaFixture : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
    public string Bootstrap => _kafka.GetBootstrapAddress();
    public Task InitializeAsync() => _kafka.StartAsync();
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();
}

/// <summary>
/// One message that the handler rejects four times, two seconds apart, in a stream of 100 messages a second over three
/// partitions and thirty keys. What does each way of retrying it cost the messages behind it, and does each key still
/// see its events in order? The tests in this class share one broker and run one after the other.
/// </summary>
public sealed class ConsumerRetryTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{
    const string FailingKey = "order-0";   // on partition 0
    const int FailingVersion = 5;
    const int FailedAttempts = 4;
    const int StreamCount = 1500;
    const int StreamEveryMs = 10;

    /// <summary>A handler that rejects order-0 version 5 the first four times it sees it.</summary>
    static Func<string, int, bool> FailsFourTimes()
    {
        var seen = 0;
        return (key, version) => key == FailingKey && version == FailingVersion && Interlocked.Increment(ref seen) <= FailedAttempts;
    }

    async Task<Measured> RunAsync(string label, Strategy strategy, int consumers)
    {
        await using var p = await Pipeline.StartAsync(kafka.Bootstrap, strategy, consumers, FailsFourTimes());
        var stream = p.ProduceStreamAsync(StreamCount, StreamEveryMs);
        await p.WaitUntilAsync(() => stream.IsCompleted && p.Handled.Count >= StreamCount, TimeSpan.FromSeconds(60), "handling the whole stream");
        await Task.Delay(500);   // anything handled twice would show up here
        var m = Measured.From(p, FailingKey, FailingVersion);
        foreach (var line in m.Lines()) output.WriteLine($"retry> {label}: {line}");
        foreach (var error in p.Errors) output.WriteLine($"retry> {label}: ERROR {error}");
        Assert.Empty(p.Errors);
        Assert.Equal(0, m.Missing);
        Assert.Equal(0, m.Duplicates);
        Assert.Equal(FailedAttempts + 1, m.AttemptsOnFailingMessage);
        return m;
    }

    [Fact]
    public async Task Blocking_in_place_stalls_every_partition_the_consumer_owns_and_keeps_the_order()
    {
        var m = await RunAsync("block in place", Strategy.BlockInPlace, consumers: 2);
        Assert.True(m.SameKey.MaxMs > 6000, "later events for the same key wait for the retries");
        Assert.True(m.SamePartition.MaxMs > 6000, "other keys in the same partition wait for the retries");
        Assert.True(m.SameConsumer.MaxMs > 6000, "the consumer's other partition waits too: the poll loop is asleep");
        Assert.True(m.OtherConsumer.MaxMs < 1000, "the other consumer's partition is not affected");
        Assert.Equal(0, m.OutOfOrder);
    }

    [Fact]
    public async Task Pausing_the_partition_stalls_only_that_partition_and_keeps_the_order()
    {
        var m = await RunAsync("pause the partition", Strategy.PauseThePartition, consumers: 2);
        Assert.True(m.SameKey.MaxMs > 6000);
        Assert.True(m.SamePartition.MaxMs > 6000);
        Assert.True(m.SameConsumer.MaxMs < 1000, "the consumer's other partition keeps moving");
        Assert.True(m.OtherConsumer.MaxMs < 1000);
        Assert.Equal(0, m.OutOfOrder);
    }

    /// <summary>
    /// A rebalance while the partition is paused. The handler rejects order-0 version 5 until the consumer has lost all its
    /// partitions and got them back, twice. A partition that is revoked while paused comes back paused, so without Resume in
    /// the partitions-revoked handler it never delivers another message.
    /// </summary>
    [Fact]
    public async Task A_partition_that_is_revoked_while_paused_delivers_again_when_it_comes_back()
    {
        var down = true;
        await using var p = await Pipeline.StartAsync(kafka.Bootstrap, Strategy.PauseThePartition, consumers: 1,
            (key, version) => key == FailingKey && version == FailingVersion && Volatile.Read(ref down));
        var stream = p.ProduceStreamAsync(StreamCount, StreamEveryMs);
        await p.WaitUntilAsync(() => p.Attempts.Any(a => !a.Ok), TimeSpan.FromSeconds(30), "the first failed attempt");
        await p.JoinAndLeaveAsync();
        Volatile.Write(ref down, false);

        try
        {
            await p.WaitUntilAsync(() => stream.IsCompleted && p.Handled.Select(h => (h.Key, h.Version)).Distinct().Count() >= StreamCount,
                TimeSpan.FromSeconds(30), "handling the whole stream");
        }
        catch (TimeoutException) { }   // the assertion below says which partition is stuck
        await stream;

        var perPartition = Enumerable.Range(0, Pipeline.Partitions)
            .Select(n => p.Handled.Where(h => h.Partition == n).Select(h => (h.Key, h.Version)).Distinct().Count()).ToArray();
        output.WriteLine($"retry> rebalance while paused: messages handled per partition: {string.Join(", ", perPartition)} of {StreamCount / Pipeline.Partitions} each; " +
            $"attempts on the failing message: {string.Join(", ", p.Attempts.Where(a => a.Key == FailingKey && a.Version == FailingVersion).Select(a => a.Consumer))}");
        foreach (var error in p.Errors) output.WriteLine($"retry> rebalance while paused: ERROR {error}");
        Assert.All(perPartition, n => Assert.Equal(StreamCount / Pipeline.Partitions, n));
        Assert.Empty(p.Errors);
        Assert.Equal(0, Measured.From(p, FailingKey, FailingVersion).OutOfOrder);
    }

    [Fact]
    public async Task A_retry_topic_stalls_nothing_and_handles_the_failed_event_after_newer_events_for_its_key()
    {
        var m = await RunAsync("retry topic", Strategy.RetryTopic, consumers: 2);
        Assert.True(m.SameKey.MaxMs < 1000, "later events for the same key are not held back...");
        Assert.True(m.NewerHandledFirst > 10, "...so they are handled before the event that failed");
        Assert.Equal(1, m.OutOfOrder);
        Assert.True(m.SamePartition.MaxMs < 1000);
        Assert.True(m.SameConsumer.MaxMs < 1000);
        Assert.True(m.OtherConsumer.MaxMs < 1000);
    }

    [Fact]
    public async Task A_retry_topic_that_parks_the_key_stalls_only_that_key_and_keeps_the_order()
    {
        var m = await RunAsync("retry topic, key parked", Strategy.RetryTopicParkingTheKey, consumers: 2);
        Assert.True(m.SameKey.MaxMs > 6000, "later events for the same key follow it through the retry topic");
        Assert.True(m.SamePartition.MaxMs < 1000, "other keys in the partition are not held back");
        Assert.True(m.SameConsumer.MaxMs < 1000);
        Assert.True(m.OtherConsumer.MaxMs < 1000);
        Assert.Equal(0, m.OutOfOrder);
    }

    /// <summary>
    /// Blocking retries that take longer than max.poll.interval.ms. The dependency behind order-0 version 5 is down for
    /// 16 s; the consumer retries every 2 s without polling, with max.poll.interval.ms=10000.
    /// </summary>
    [Fact]
    public async Task Blocking_retries_longer_than_max_poll_interval_hand_the_partition_to_the_other_consumer_and_the_message_is_handled_twice()
    {
        const double downMs = 16_000;
        double? firstAttemptAt = null;
        var gate = new object();
        Pipeline? pipeline = null;
        bool Fails(string key, int version)
        {
            if (key != FailingKey || version != FailingVersion) return false;
            lock (gate)
            {
                firstAttemptAt ??= pipeline!.Clock.Elapsed.TotalMilliseconds;
                return pipeline!.Clock.Elapsed.TotalMilliseconds < firstAttemptAt + downMs;
            }
        }

        await using var p = pipeline = await Pipeline.StartAsync(kafka.Bootstrap, Strategy.BlockInPlace, consumers: 2, Fails, config =>
        {
            config.MaxPollIntervalMs = 10_000;
            config.SessionTimeoutMs = 6_000;   // must not be larger than max.poll.interval.ms
        });
        var stream = p.ProduceStreamAsync(StreamCount, StreamEveryMs);
        await p.WaitUntilAsync(() => stream.IsCompleted && p.Handled.Select(h => (h.Key, h.Version)).Distinct().Count() >= StreamCount,
            TimeSpan.FromSeconds(90), "handling the whole stream");
        await Task.Delay(3000);

        var attempts = p.Attempts.Where(a => a.Key == FailingKey && a.Version == FailingVersion).OrderBy(a => a.AtMs).ToList();
        var start = attempts[0].AtMs;
        var handled = p.Handled.ToList();
        var failingHandled = handled.Count(h => h.Key == FailingKey && h.Version == FailingVersion);
        var handledTwice = handled.GroupBy(h => (h.Key, h.Version)).Count(g => g.Count() > 1);
        var second = attempts.FirstOrDefault(a => a.Consumer != attempts[0].Consumer);
        const string label = "block past max.poll.interval.ms";
        output.WriteLine($"retry> {label}: attempts on the failing message: {attempts.Count}, " +
            string.Join(", ", attempts.GroupBy(a => a.Consumer).Select(g => $"{g.Count()} by {g.Key}")) +
            $"; handled successfully {failingHandled} times");
        output.WriteLine($"retry> {label}: second consumer's first attempt {(second is null ? "-" : $"{(second.AtMs - start) / 1000:F1} s")} after the first consumer's first attempt; " +
            $"successes at {string.Join(", ", attempts.Where(a => a.Ok).Select(a => $"{(a.AtMs - start) / 1000:F1} s ({a.Consumer})"))}");
        output.WriteLine($"retry> {label}: messages handled more than once: {handledTwice} of {StreamCount}; never handled: {StreamCount - handled.Select(h => (h.Key, h.Version)).Distinct().Count()}");
        foreach (var error in p.Errors) output.WriteLine($"retry> {label}: reported {error}");

        Assert.Equal(2, attempts.Select(a => a.Consumer).Distinct().Count());
        Assert.True(failingHandled >= 2, "both consumers handled the message");
        Assert.Contains(p.Errors, e => e.Contains(nameof(ErrorCode.Local_MaxPollExceeded)));
    }
}
