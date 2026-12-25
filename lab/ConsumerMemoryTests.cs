using Xunit.Abstractions;

namespace KafkaConsumerMemory.Tests;

/// <summary>
/// How much does a Confluent.Kafka consumer hold in memory when it starts on a backlog and its handler is slower than the
/// fetching? Every run starts a consumer in its own process (see <see cref="Probe"/>), lets it read a topic that already
/// holds 240 MB, and samples the process's resident memory, its managed heap and librdkafka's own queue statistics.
/// The tests share one broker and run one after the other.
/// </summary>
public sealed class ConsumerMemoryTests(BacklogFixture kafka, ITestOutputHelper output) : IClassFixture<BacklogFixture>
{
    const double Mb = 1024 * 1024;

    /// <summary>A consumer of the 1,000-byte messages whose handler takes 5 ms, watched for 10 s.</summary>
    ProbeOptions Big(params int[] partitions) => new() { Bootstrap = kafka.Bootstrap, Topic = kafka.Big, Partitions = partitions, HandlerMs = 5, Seconds = 10 };
    /// <summary>The same for the 100-byte messages.</summary>
    ProbeOptions Small(params int[] partitions) => new() { Bootstrap = kafka.Bootstrap, Topic = kafka.Small, Partitions = partitions, HandlerMs = 5, Seconds = 10 };

    async Task<ProbeResult> HoldAsync(string label, ProbeOptions options)
    {
        var r = await ProbeResult.RunAsync(options);
        output.WriteLine($"mem> {label}: {r.Held}");
        output.WriteLine($"steps> {label}: " + string.Join(" ", r.Samples.Select(x => $"{ProbeResult.QueuedBytes(x) / Mb:F1}/{x.ReceivedBytes / Mb:F1}")));
        Check(label, r);
        return r;
    }

    /// <summary>A handler that takes no time, reading until 240,000 messages or 15 s.</summary>
    async Task<ProbeResult> DrainAsync(string label, ProbeOptions options)
    {
        var r = await ProbeResult.RunAsync(options with { HandlerMs = 0, Seconds = 15, StopAfterMessages = 240_000 });
        output.WriteLine($"mem> drain, {label}: {r.Drained}");
        Check(label, r);
        return r;
    }

    void Check(string label, ProbeResult r)
    {
        foreach (var e in r.End.Errors) output.WriteLine($"mem> {label}: ERROR {e}");
        Assert.Empty(r.End.Errors);
        Assert.Equal(0, r.End.Gaps);      // every partition is read in offset order,
        Assert.Equal(0, r.End.Repeats);   // each message once
    }

    [Fact]
    public async Task With_the_defaults_a_slow_consumer_holds_63_to_65_MB_outside_the_managed_heap_whatever_the_partition_count()
    {
        var three = await HoldAsync("defaults, 3 partitions", Big(0, 1, 2));
        var one = await HoldAsync("defaults, 1 partition", Big(0));

        foreach (var r in new[] { three, one })
        {
            Assert.InRange(r.PeakQueuedMb, 60, 72);           // queued.max.messages.kbytes = 65536 is 65,536,000 bytes (62.5 MB here: librdkafka multiplies by 1,000), plus the fetch that crossed it
            Assert.InRange(r.PeakRssGrowthMb, 70, 160);       // the process grew by more than the queue holds...
            Assert.True(r.PeakGcHeapMb < 20, "...and the managed heap shows almost none of it");
        }
        Assert.True(Math.Abs(three.PeakQueuedMb - one.PeakQueuedMb) < 8, "the limit is for the consumer, not for each partition");

        // librdkafka's statistics report that one shared queue under every partition: adding the partitions up counts it three times.
        var top = three.Samples.MaxBy(ProbeResult.QueuedBytes)!;
        output.WriteLine("mem> defaults, 3 partitions: fetchq_size per partition at the peak: " + string.Join(", ", top.Queues.Select(q => $"{q.Bytes / Mb:F1} MB")));
        Assert.Equal(3, top.Queues.Length);
        Assert.True(top.Queues.Max(q => q.Bytes) - top.Queues.Min(q => q.Bytes) < 1 * Mb);
    }

    [Fact]
    public async Task Three_consumers_in_one_process_hold_three_queues()
    {
        var r = await HoldAsync("defaults, 3 consumers with 1 partition each", Big(0, 1, 2) with { Consumers = 3 });
        Assert.InRange(r.PeakQueuedMb, 180, 216);
        Assert.True(r.PeakRssGrowthMb > 200);
    }

    [Fact]
    public async Task A_lower_queued_max_messages_kbytes_lowers_the_memory()
    {
        var r = await HoldAsync("queued.max.messages.kbytes=4096", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096 });
        var quick = await HoldAsync("queued.max.messages.kbytes=4096, fetch.queue.backoff.ms=10", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, FetchQueueBackoffMs = 10 });
        foreach (var x in new[] { r, quick })
        {
            Assert.InRange(x.PeakQueuedMb, 3.9, 8.5);   // the limit (4,096,000 bytes = 3.9 MB) plus one fetch response, which librdkafka caps at the limit as well
            Assert.True(x.PeakRssGrowthMb < 45);
        }
    }

    [Fact]
    public async Task The_limit_is_overshot_by_one_fetch_response_so_larger_fetches_mean_more_memory()
    {
        // 16 MB per partition instead of 1 MB: one response for three partitions can now carry 48 MB.
        // The broker sends whole batches only, so each partition's share of a response is the same size, a little under 16 MB,
        // and the queue grows in steps of one share. The control reads one partition: it stops at the first step over the limit.
        // With three partitions the last response can carry two shares more. How many it carries depends on which partitions
        // were ready when the request left, so the peak differs per run (seen: 75.3 and 105.6 MB).
        const double limit = 65_536_000 / Mb, partitionFetch = 16, handled = 10 / 0.005 * BacklogFixture.BigBytes / Mb;   // at most 2,000 messages leave the queue in the 10 s
        const double mostWithDefaultFetches = limit + 3 * 1;
        var control = await HoldAsync("defaults, max.partition.fetch.bytes=16 MB, 1 partition", Big(0) with { MaxPartitionFetchBytes = 16 << 20 });
        var defaults = await HoldAsync("defaults, max.partition.fetch.bytes=16 MB", Big(0, 1, 2) with { MaxPartitionFetchBytes = 16 << 20 });
        Assert.InRange(control.PeakQueuedMb, mostWithDefaultFetches, limit + partitionFetch);
        Assert.InRange(defaults.PeakQueuedMb, control.PeakQueuedMb - handled, control.PeakQueuedMb + 2 * partitionFetch);

        // With queued.max.messages.kbytes=4096 librdkafka lowers fetch.max.bytes to that limit too, unless the application sets it.
        // Three rows to tell the two fetch settings apart: each one alone, then both.
        var onlyFetchMax = await HoldAsync("queued.max.messages.kbytes=4096, fetch.max.bytes=50 MB",
            Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, FetchMaxBytes = 52428800 });
        var onlyPartitionFetch = await HoldAsync("queued.max.messages.kbytes=4096, max.partition.fetch.bytes=16 MB",
            Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, MaxPartitionFetchBytes = 16 << 20 });
        var both = await HoldAsync("queued.max.messages.kbytes=4096, max.partition.fetch.bytes=16 MB, fetch.max.bytes=50 MB",
            Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, MaxPartitionFetchBytes = 16 << 20, FetchMaxBytes = 52428800 });

        Assert.InRange(onlyFetchMax.PeakQueuedMb, 3.9, 9.5);          // measured 6.4 MB, the same as without it
        Assert.InRange(onlyPartitionFetch.PeakQueuedMb, 3.9, 10.5);   // measured 7.4 MB
        Assert.InRange(both.PeakQueuedMb, 10.5, 60);                  // measured 14.9 MB: more than either alone; the cause of that number is not known
        Assert.True(both.PeakQueuedMb > onlyFetchMax.PeakQueuedMb + 3);
        Assert.True(both.PeakQueuedMb > onlyPartitionFetch.PeakQueuedMb + 3);
    }

    [Fact]
    public async Task Small_messages_stop_at_queued_min_messages_and_cost_several_times_their_size()
    {
        var three = await HoldAsync("100-byte messages, defaults, 3 partitions", Small(0, 1, 2));
        var one = await HoldAsync("100-byte messages, defaults, 1 partition", Small(0));
        foreach (var r in new[] { three, one })
        {
            Assert.InRange(r.PeakQueuedMessages, 100_000, 135_000);   // queued.min.messages = 100000, counted for the consumer's queue
            Assert.True(r.PeakQueuedMb < 16);
            Assert.True(r.PeakRssGrowthMb > 2.5 * r.PeakQueuedMb, "the process grows by several times the bytes that are queued");
        }

        var lowered = await HoldAsync("100-byte messages, queued.min.messages=10000, 3 partitions", Small(0, 1, 2) with { QueuedMinMessages = 10_000 });
        Assert.InRange(lowered.PeakQueuedMessages, 10_000, 45_000);
        Assert.True(lowered.PeakRssGrowthMb < three.PeakRssGrowthMb - 15);
    }

    [Fact]
    public async Task Pause_drops_the_queued_messages_and_resume_fetches_them_again()
    {
        var r = await ProbeResult.RunAsync(Big(0, 1, 2) with { Seconds = 20, PauseAt = 8, ResumeAt = 14 });
        Check("pause", r);
        Sample At(double second) => r.Samples.Last(s => s.AtSeconds <= second);
        var before = At(7.5);
        var during = At(13.5);   // 5.5 s into the pause
        var after = At(20.5);
        foreach (var (name, s) in new[] { ("before the pause", before), ("5.5 s into the pause", during), ("6 s after the resume", after) })
            output.WriteLine($"mem> pause, {name}: queued {ProbeResult.QueuedBytes(s) / Mb:F1} MB; process memory {s.RssBytes / Mb:F0} MB; fetched from the broker so far {s.ReceivedBytes / Mb:F0} MB; handled {s.Handled}");

        Assert.True(ProbeResult.QueuedBytes(before) > 55 * Mb);
        Assert.Equal(0, ProbeResult.QueuedBytes(during));
        Assert.True(before.RssBytes - during.RssBytes > 40 * Mb, "the memory went back to the operating system");
        Assert.True(ProbeResult.QueuedBytes(after) > 55 * Mb, "after Resume the queue filled up again");
        Assert.True(after.ReceivedBytes > 1.7 * before.ReceivedBytes, "and its contents were fetched a second time");
        Assert.Equal(during.Handled, r.Samples.Where(s => s.AtSeconds is > 9 and < 13.9).Min(s => s.Handled));   // nothing is handled while paused
    }

    [Fact]
    public async Task A_lower_limit_slows_a_fast_consumer_until_fetch_queue_backoff_ms_is_lowered_too()
    {
        var defaults = await DrainAsync("defaults", Big(0, 1, 2));
        var mb16 = await DrainAsync("queued.max.messages.kbytes=16384", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 16384 });
        var mb4 = await DrainAsync("queued.max.messages.kbytes=4096", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096 });
        var mb1 = await DrainAsync("queued.max.messages.kbytes=1024", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 1024 });
        var mb4Backoff100 = await DrainAsync("queued.max.messages.kbytes=4096, fetch.queue.backoff.ms=100", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, FetchQueueBackoffMs = 100 });
        var mb4Backoff10 = await DrainAsync("queued.max.messages.kbytes=4096, fetch.queue.backoff.ms=10", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 4096, FetchQueueBackoffMs = 10 });
        var mb1Backoff10 = await DrainAsync("queued.max.messages.kbytes=1024, fetch.queue.backoff.ms=10", Big(0, 1, 2) with { QueuedMaxMessagesKbytes = 1024, FetchQueueBackoffMs = 10 });
        var small = await DrainAsync("100-byte messages, defaults", Small(0, 1, 2));
        var smallLowered = await DrainAsync("100-byte messages, queued.min.messages=10000", Small(0, 1, 2) with { QueuedMinMessages = 10_000 });
        var smallLoweredBackoff10 = await DrainAsync("100-byte messages, queued.min.messages=10000, fetch.queue.backoff.ms=10", Small(0, 1, 2) with { QueuedMinMessages = 10_000, FetchQueueBackoffMs = 10 });

        Assert.True(defaults.MbPerSecond > 1.5 * mb4.MbPerSecond, "kbytes=4096 is slower than the default");
        Assert.True(defaults.MbPerSecond > 3 * mb1.MbPerSecond, "and so is kbytes=1024");
        Assert.True(mb4Backoff10.MbPerSecond > 1.5 * mb4.MbPerSecond, "a shorter backoff gives most of it back");
        Assert.True(mb1Backoff10.MbPerSecond > 3 * mb1.MbPerSecond);
        Assert.True(small.MessagesPerSecond > 1.5 * smallLowered.MessagesPerSecond, "the same for queued.min.messages");
        Assert.True(smallLoweredBackoff10.MessagesPerSecond > 1.5 * smallLowered.MessagesPerSecond);
        _ = (mb16, mb4Backoff100);   // reported, not asserted
    }
}
