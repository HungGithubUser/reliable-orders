using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;

namespace KafkaConsumerMemory.Tests;

/// <summary>What one probe run is asked to do. Null settings are left at the librdkafka default.</summary>
public sealed record ProbeOptions
{
    public string Bootstrap { get; init; } = "";
    public string Topic { get; init; } = "";
    /// <summary>The partitions to read from the beginning, dealt round-robin over the consumers.</summary>
    public int[] Partitions { get; init; } = [];
    public int Consumers { get; init; } = 1;
    public int? QueuedMaxMessagesKbytes { get; init; }
    public int? QueuedMinMessages { get; init; }
    public int? FetchMaxBytes { get; init; }
    public int? MaxPartitionFetchBytes { get; init; }
    public int? FetchQueueBackoffMs { get; init; }
    /// <summary>How long the handler takes for one message.</summary>
    public int HandlerMs { get; init; }
    /// <summary>The run ends after this many seconds...</summary>
    public double Seconds { get; init; } = 15;
    /// <summary>...or when this many messages have been handled, whichever is first.</summary>
    public long StopAfterMessages { get; init; } = long.MaxValue;
    /// <summary>Pause every assigned partition at this second (the consumer keeps polling).</summary>
    public double? PauseAt { get; init; }
    public double? ResumeAt { get; init; }
}

/// <summary>One partition's local queue as librdkafka's statistics report it.</summary>
public sealed record QueueStat(int Consumer, int Partition, long Messages, long Bytes);

/// <summary>The process, twice a second.</summary>
public sealed record Sample(double AtSeconds, long RssBytes, long GcHeapBytes, long Handled, long ReceivedBytes, bool Paused, QueueStat[] Queues);

public sealed record ProbeEnd(long RssBeforeBytes, double ElapsedSeconds, double CpuSeconds, long Handled, long HandledBytes, long Gaps, long Repeats, string[] Errors);

/// <summary>
/// A process that only consumes. The tests start it with "dotnet KafkaConsumerMemory.Tests.dll probe {json}" so that its memory
/// is the consumer's memory: the producer that wrote the backlog and the broker live in other processes.
/// It prints one JSON line per sample and one at the end.
/// </summary>
public static class Probe
{
    public static int Main(string[] args)
    {
        if (args.Length == 2 && args[0] == "probe") return Run(JsonSerializer.Deserialize<ProbeOptions>(args[1])!);
        Console.Error.WriteLine("This is a test assembly: run it with dotnet test.");
        return 1;
    }

    static int Run(ProbeOptions o)
    {
        var stats = new ConcurrentDictionary<(int Consumer, int Partition), QueueStat>();
        var received = new ConcurrentDictionary<int, long>();
        var errors = new ConcurrentQueue<string>();
        var consumers = new List<IConsumer<Ignore, byte[]>>();
        for (var i = 0; i < o.Consumers; i++)
        {
            var c = i;
            var config = new ConsumerConfig
            {
                BootstrapServers = o.Bootstrap,
                GroupId = $"probe-{Guid.NewGuid():N}",
                EnableAutoCommit = false,
                StatisticsIntervalMs = 1000,
                QueuedMaxMessagesKbytes = o.QueuedMaxMessagesKbytes,
                QueuedMinMessages = o.QueuedMinMessages,
                FetchMaxBytes = o.FetchMaxBytes,
                MaxPartitionFetchBytes = o.MaxPartitionFetchBytes,
                FetchQueueBackoffMs = o.FetchQueueBackoffMs,
            };
            consumers.Add(new ConsumerBuilder<Ignore, byte[]>(config)
                .SetErrorHandler((_, e) => errors.Enqueue(e.ToString()))
                .SetStatisticsHandler((_, json) =>
                {
                    using var doc = JsonDocument.Parse(json);
                    received[c] = doc.RootElement.GetProperty("rxmsg_bytes").GetInt64();   // message bytes fetched from the broker so far
                    if (!doc.RootElement.GetProperty("topics").TryGetProperty(o.Topic, out var topic)) return;
                    foreach (var p in topic.GetProperty("partitions").EnumerateObject())
                    {
                        var id = int.Parse(p.Name);
                        if (id < 0) continue;
                        stats[(c, id)] = new QueueStat(c, id, p.Value.GetProperty("fetchq_cnt").GetInt64(), p.Value.GetProperty("fetchq_size").GetInt64());
                    }
                })
                .Build());
        }

        // The runtime and the idle clients are the baseline; what is added after this line is the consuming.
        Thread.Sleep(1500);
        GC.Collect();
        var rssBefore = Rss();

        long handled = 0, handledBytes = 0, gaps = 0, repeats = 0;
        var paused = false;
        var cpuBefore = Cpu();
        var clock = Stopwatch.StartNew();
        var stop = new CancellationTokenSource();
        var threads = consumers.Select((consumer, c) => new Thread(() =>
        {
            try
            {
                var mine = o.Partitions.Where((_, index) => index % o.Consumers == c).ToList();
                consumer.Assign(mine.Select(p => new TopicPartitionOffset(o.Topic, p, Offset.Beginning)));
                var next = mine.ToDictionary(p => p, _ => 0L);
                var isPaused = false;
                while (!stop.IsCancellationRequested)
                {
                    var t = clock.Elapsed.TotalSeconds;
                    var shouldPause = o.PauseAt is { } from && t >= from && !(o.ResumeAt is { } to && t >= to);
                    if (shouldPause != isPaused)
                    {
                        if (shouldPause) consumer.Pause(consumer.Assignment); else consumer.Resume(consumer.Assignment);
                        isPaused = paused = shouldPause;
                    }

                    var result = consumer.Consume(TimeSpan.FromMilliseconds(100));
                    if (result is null) continue;
                    var expected = next[result.Partition.Value];
                    if (result.Offset.Value > expected) Interlocked.Increment(ref gaps);
                    if (result.Offset.Value < expected) Interlocked.Increment(ref repeats);
                    next[result.Partition.Value] = result.Offset.Value + 1;
                    Interlocked.Add(ref handledBytes, result.Message.Value.Length);
                    if (o.HandlerMs > 0) Thread.Sleep(o.HandlerMs);
                    if (Interlocked.Increment(ref handled) >= o.StopAfterMessages) stop.Cancel();
                }
            }
            catch (Exception e) { errors.Enqueue(e.ToString()); stop.Cancel(); }
        })).ToList();
        threads.ForEach(t => t.Start());

        while (!stop.IsCancellationRequested && clock.Elapsed.TotalSeconds < o.Seconds)
        {
            stop.Token.WaitHandle.WaitOne(500);
            Console.WriteLine("sample " + JsonSerializer.Serialize(new Sample(clock.Elapsed.TotalSeconds, Rss(), GC.GetTotalMemory(false),
                Interlocked.Read(ref handled), received.Values.Sum(), paused, [.. stats.Values.OrderBy(q => q.Consumer).ThenBy(q => q.Partition)])));
        }
        var elapsed = clock.Elapsed.TotalSeconds;
        var cpu = Cpu() - cpuBefore;
        stop.Cancel();
        threads.ForEach(t => t.Join());
        Console.WriteLine("end " + JsonSerializer.Serialize(new ProbeEnd(rssBefore, elapsed, cpu, handled, handledBytes, gaps, repeats, [.. errors])));
        consumers.ForEach(c => c.Close());
        return 0;
    }

    static double Cpu()
    {
        using var me = Process.GetCurrentProcess();
        return me.TotalProcessorTime.TotalSeconds;
    }

    /// <summary>Resident set size: what a container's memory limit is compared with.</summary>
    static long Rss()
    {
        if (OperatingSystem.IsLinux())
            foreach (var line in File.ReadLines("/proc/self/status"))
                if (line.StartsWith("VmRSS:"))
                    return long.Parse(line.Split(' ', StringSplitOptions.RemoveEmptyEntries)[1]) * 1024;
        using var me = Process.GetCurrentProcess();
        return me.WorkingSet64;
    }
}
