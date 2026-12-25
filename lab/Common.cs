using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace KafkaGaps;

public sealed class Broker : IAsyncLifetime
{
    public readonly KafkaContainer Kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0").Build();
    public string Boot => Kafka.GetBootstrapAddress();
    public Task InitializeAsync() => Kafka.StartAsync();
    public Task DisposeAsync() => Kafka.DisposeAsync().AsTask();

    public async Task Create(string topic, int partitions)
    {
        using var a = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Boot }).Build();
        await a.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        await Task.Delay(1000);
    }

    public async Task<string> Group(string group)
    {
        using var a = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Boot }).Build();
        try
        {
            var d = (await a.DescribeConsumerGroupsAsync([group], new() { RequestTimeout = TimeSpan.FromSeconds(3) })).ConsumerGroupDescriptions[0];
            return $"{d.State}, {d.Members.Count} members with [{string.Join(" | ", d.Members.Select(m => string.Join(",", m.Assignment.TopicPartitions.Select(p => p.Partition.Value))))}]";
        }
        catch (Exception e) { return e.Message; }
    }
}

/// <summary>One consumer process and everything it printed.</summary>
sealed class Child
{
    [DllImport("libc")] static extern int kill(int pid, int sig);
    static readonly string Exe = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../child/bin/Debug/net10.0/Child"));

    readonly Process _p; readonly List<(DateTime At, int P, long O)> _handled = []; readonly List<(DateTime At, string Text)> _notes = [];
    public readonly string Name;

    public Child(string name, params string[] args)
    {
        Name = name;
        var cpu = args.FirstOrDefault(a => a is "cpu0" or "cpu1");   // these processes share one CPU
        var si = new ProcessStartInfo(cpu != null ? "taskset" : Exe) { RedirectStandardOutput = true };
        if (cpu != null) foreach (var a in new[] { "-c", cpu[3..], Exe }) si.ArgumentList.Add(a);
        foreach (var a in args) si.ArgumentList.Add(a);
        _p = Process.Start(si)!;
        _p.OutputDataReceived += (_, e) =>
        {
            if (e.Data is not { } line) return;
            var x = line.Split(' ', 2); if (!long.TryParse(x[0], CultureInfo.InvariantCulture, out var ticks)) return;
            var at = new DateTime(ticks, DateTimeKind.Utc);
            lock (_notes)
                if (x[1].StartsWith('#')) _notes.Add((at, x[1][2..]));
                else { var y = x[1].Split(' '); _handled.Add((at, int.Parse(y[0]), long.Parse(y[1]))); }
        };
        _p.BeginOutputReadLine();
    }

    public List<(DateTime At, int P, long O)> Handled { get { lock (_notes) return [.. _handled]; } }
    public List<(DateTime At, string Text)> Notes { get { lock (_notes) return [.. _notes]; } }
    public DateTime? When(string note) { foreach (var n in Notes) if (n.Text.StartsWith(note)) return n.At; return null; }
    public void Signal(int sig) { if (kill(_p.Id, sig) != 0) throw new Exception("kill failed"); }
    public async Task<bool> Exited(double seconds)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(Math.Max(0.1, seconds)));
        try { await _p.WaitForExitAsync(cts.Token); return true; } catch (OperationCanceledException) { return false; }
    }
    public void End() { if (!_p.HasExited) _p.Kill(); }

    public static async Task<bool> Until(Func<bool> done, double seconds)
    {
        var sw = Stopwatch.StartNew();
        while (!done()) { if (sw.Elapsed.TotalSeconds > seconds) return false; await Task.Delay(50); }
        return true;
    }
}
