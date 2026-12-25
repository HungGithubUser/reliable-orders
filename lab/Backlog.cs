using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;

namespace KafkaConsumerMemory.Tests;

/// <summary>
/// One broker with two topics that already hold a backlog, written once for all tests:
/// "big" has 80,000 messages of 1,000 bytes in each of 3 partitions (240 MB),
/// "small" has 250,000 messages of 100 bytes in each of 3 partitions (75 MB).
/// </summary>
public sealed class BacklogFixture : IAsyncLifetime
{
    public const int Partitions = 3;
    public const int BigPerPartition = 80_000, BigBytes = 1_000;
    public const int SmallPerPartition = 250_000, SmallBytes = 100;

    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
    public string Bootstrap => _kafka.GetBootstrapAddress();
    public string Big { get; } = $"big-{Guid.NewGuid():N}";
    public string Small { get; } = $"small-{Guid.NewGuid():N}";

    public async Task InitializeAsync()
    {
        await _kafka.StartAsync();
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build())
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = Big, NumPartitions = Partitions, ReplicationFactor = 1 },
                new TopicSpecification { Name = Small, NumPartitions = Partitions, ReplicationFactor = 1 },
            ]);
        Fill(Big, BigPerPartition, BigBytes);
        Fill(Small, SmallPerPartition, SmallBytes);
    }

    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    /// <summary>Random bytes, so nothing compresses, written partition by partition so that offsets run 0..perPartition-1.</summary>
    void Fill(string topic, int perPartition, int bytes)
    {
        var noise = new byte[1 << 20];
        Random.Shared.NextBytes(noise);
        var failed = 0;
        using var producer = new ProducerBuilder<Null, byte[]>(new ProducerConfig
        {
            BootstrapServers = Bootstrap, EnableIdempotence = true, LingerMs = 20, BatchSize = 1_000_000,
        }).Build();
        for (var partition = 0; partition < Partitions; partition++)
            for (var i = 0; i < perPartition; i++)
            {
                var value = noise.AsSpan(Random.Shared.Next(noise.Length - bytes), bytes).ToArray();
                while (true)
                {
                    try
                    {
                        producer.Produce(new TopicPartition(topic, partition), new Message<Null, byte[]> { Value = value },
                            report => { if (report.Error.IsError) Interlocked.Increment(ref failed); });
                        break;
                    }
                    catch (ProduceException<Null, byte[]> e) when (e.Error.Code == ErrorCode.Local_QueueFull) { producer.Poll(TimeSpan.FromMilliseconds(50)); }
                }
            }
        producer.Flush(TimeSpan.FromSeconds(120));
        if (failed > 0) throw new InvalidOperationException($"{failed} messages were not written to {topic}");
    }
}

/// <summary>What a probe process reported.</summary>
public sealed record ProbeResult(IReadOnlyList<Sample> Samples, ProbeEnd End)
{
    const double Mb = 1024 * 1024;

    /// <summary>Queued bytes per consumer in one sample: the largest value any of its partitions reports (see the test on how librdkafka counts).</summary>
    public static long QueuedBytes(Sample s) => s.Queues.GroupBy(q => q.Consumer).Sum(g => g.Max(q => q.Bytes));
    public static long QueuedMessages(Sample s) => s.Queues.GroupBy(q => q.Consumer).Sum(g => g.Max(q => q.Messages));

    public double QueuedMbAt(Func<Sample, bool> when) => Samples.Where(when).Max(QueuedBytes) / Mb;
    public double PeakQueuedMb => Samples.Max(QueuedBytes) / Mb;
    public long PeakQueuedMessages => Samples.Max(QueuedMessages);
    public double PeakRssGrowthMb => (Samples.Max(s => s.RssBytes) - End.RssBeforeBytes) / Mb;
    public double RssBeforeMb => End.RssBeforeBytes / Mb;
    public double PeakGcHeapMb => Samples.Max(s => s.GcHeapBytes) / Mb;
    public double MessagesPerSecond => End.Handled / End.ElapsedSeconds;
    public double MbPerSecond => End.HandledBytes / Mb / End.ElapsedSeconds;

    /// <summary>Process memory added per queued message beyond the message's own bytes, at the sample with the most memory.</summary>
    public double OverheadBytesPerMessage
    {
        get
        {
            var top = Samples.MaxBy(s => s.RssBytes)!;
            return (top.RssBytes - End.RssBeforeBytes - QueuedBytes(top)) / (double)Math.Max(1, QueuedMessages(top));
        }
    }

    public string Held => $"queued peak {PeakQueuedMb:F1} MB in {PeakQueuedMessages} messages; process memory {RssBeforeMb:F0} MB before, +{PeakRssGrowthMb:F0} MB at peak " +
                          $"({OverheadBytesPerMessage:F0} bytes per queued message beyond its payload); managed heap peak {PeakGcHeapMb:F1} MB; " +
                          $"handled {End.Handled} in {End.ElapsedSeconds:F1} s; cpu {End.CpuSeconds:F2} s";

    public string Drained => $"{End.Handled} messages, {End.HandledBytes / Mb:F0} MB in {End.ElapsedSeconds:F1} s: {MbPerSecond:F1} MB/s, {MessagesPerSecond:F0} messages/s";

    public static async Task<ProbeResult> RunAsync(ProbeOptions options)
    {
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(Probe).Assembly.Location);
        start.ArgumentList.Add("probe");
        start.ArgumentList.Add(JsonSerializer.Serialize(options));
        using var process = Process.Start(start)!;
        var stderr = process.StandardError.ReadToEndAsync();
        var samples = new List<Sample>();
        ProbeEnd? end = null;
        while (await process.StandardOutput.ReadLineAsync() is { } line)
        {
            if (line.StartsWith("sample ")) samples.Add(JsonSerializer.Deserialize<Sample>(line[7..])!);
            else if (line.StartsWith("end ")) end = JsonSerializer.Deserialize<ProbeEnd>(line[4..]);
        }
        await process.WaitForExitAsync();
        if (end is null || process.ExitCode != 0) throw new InvalidOperationException($"the probe exited with {process.ExitCode}: {await stderr}");
        return new ProbeResult(samples, end);
    }
}
