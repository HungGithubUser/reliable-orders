using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace D11.KafkaFlowTests;

public sealed class KafkaFixture : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithName($"d11-b-kafka-{Guid.NewGuid():N}")
        .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 750_000_000).Build();
    public string Bootstrap { get; private set; } = "";
    public async Task InitializeAsync() { await _kafka.StartAsync(); Bootstrap = _kafka.GetBootstrapAddress(); }
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();
}

public sealed record Ev(string Kind, int Process, int Partition, long Offset, int Key, int Seq, long Ticks);

// One topic, one group and the consumer processes of one case.
public sealed class Case(KafkaFixture kafka, ITestOutputHelper output, string name, int partitions) : IAsyncDisposable
{
    public const int Keys = 100;
    public readonly string Topic = $"orders-{Guid.NewGuid():N}", Group = $"g-{Guid.NewGuid():N}";
    public readonly List<Child> Children = [];
    readonly int[] _produced = new int[partitions];
    int _seq;

    public Settings Settings => new(kafka.Bootstrap, Topic, Group);
    public int Total => _seq;

    public async Task CreateAsync(int messages)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Bootstrap }).Build();
        for (var attempt = 1; ; attempt++)
            try { await admin.CreateTopicsAsync([new TopicSpecification { Name = Topic, NumPartitions = partitions, ReplicationFactor = 1 }]); break; }
            catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists)) { break; }
            catch (KafkaException) when (attempt < 5) { await Task.Delay(3000); }
        Produce(messages);
    }

    // Keys order-00..order-99 round robin; the partition is key % partitions, so each worker and partition gets an equal share.
    public void Produce(int messages)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = kafka.Bootstrap, EnableIdempotence = true }).Build();
        var failed = 0;
        for (var i = 0; i < messages; i++, _seq++)
        {
            var key = _seq % Keys;
            _produced[key % partitions]++;
            producer.Produce(new TopicPartition(Topic, key % partitions),
                new Message<string, string> { Key = $"order-{key:D2}", Value = JsonSerializer.Serialize(new OrderMessage(key, _seq)) },
                r => { if (r.Error.IsError) Interlocked.Increment(ref failed); });
        }
        producer.Flush(TimeSpan.FromSeconds(60));
        Assert.Equal(0, failed);
    }

    public Child Start(Settings s) { var c = new Child(Children.Count, s); Children.Add(c); return c; }

    public async Task<long[]> CommittedAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Bootstrap }).Build();
        var tps = Enumerable.Range(0, partitions).Select(p => new TopicPartition(Topic, p)).ToList();
        for (var attempt = 1; ; attempt++)
            try
            {
                var r = await admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(Group, tps)]);
                return [.. r[0].Partitions.OrderBy(p => p.Partition.Value).Select(p => Math.Max(0, p.Offset.Value))];   // none = 0 (Earliest)
            }
            catch (KafkaException) when (attempt < 10) { await Task.Delay(1000); }
    }

    // Returns as soon as the committed offset of partition 0 moves.
    public async Task WaitForNextCommitAsync(int seconds)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Bootstrap }).Build();
        async Task<long> Now() => (await admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(Group, [new TopicPartition(Topic, 0)])]))[0].Partitions[0].Offset.Value;
        var clock = Stopwatch.StartNew();
        for (var before = await Now(); await Now() == before; await Task.Delay(10))
            if (clock.Elapsed.TotalSeconds > seconds) throw new TimeoutException($"{name}: no commit seen");
    }

    public async Task WaitAllCommittedAsync(int seconds)
    {
        var clock = Stopwatch.StartNew();
        while (!(await CommittedAsync()).SequenceEqual(_produced.Select(p => (long)p)))
        {
            if (clock.Elapsed.TotalSeconds > seconds)
                throw new TimeoutException($"{name}: committed [{string.Join(",", await CommittedAsync())}] of [{string.Join(",", _produced)}]; log: {string.Join(" | ", Children.SelectMany(c => c.Log).Distinct().Take(30))}");
            await Task.Delay(500);
        }
    }

    // Settled = every started handler of a living process has finished and nothing new has started for 15 s (three commit intervals).
    // Waiting for "everything committed" is wrong here: with lost messages, or with naive commits, that moment may never come.
    public async Task<long[]> SettleAsync(int seconds)
    {
        var clock = Stopwatch.StartNew();
        while (true)
        {
            var events = Children.Where(c => !c.Killed).SelectMany(c => c.Events).ToList();
            var open = events.Count(e => e.Kind == "start") - events.Count(e => e.Kind is "done" or "throw");
            if (events.Count > 0 && open == 0 && DateTime.UtcNow.Ticks - events.Max(e => e.Ticks) > TimeSpan.FromSeconds(15).Ticks) return await CommittedAsync();
            if (clock.Elapsed.TotalSeconds > seconds) throw new TimeoutException($"{name}: not settled, {open} handlers open");
            await Task.Delay(500);
        }
    }

    // After producing: first see as many messages started as were produced, then settle. Without this the old quiet period counts.
    public async Task<long[]> SettleNewAsync(int fromSeq, int seconds)
    {
        var clock = Stopwatch.StartNew();
        while (Events.Where(e => e.Kind == "start" && e.Seq >= fromSeq).Select(e => e.Seq).Distinct().Count() < Total - fromSeq)
        {
            if (clock.Elapsed.TotalSeconds > seconds) throw new TimeoutException($"{name}: new messages not all started");
            await Task.Delay(200);
        }
        return await SettleAsync(seconds);
    }

    public long[] Produced => [.. _produced.Select(p => (long)p)];

    public List<Ev> Events => [.. Children.SelectMany(c => c.Events).OrderBy(e => e.Ticks)];
    public List<Ev> Of(string kind) => [.. Events.Where(e => e.Kind == kind)];

    // Lost = never finished by any process. Again = extra starts of a message.
    // KeysBack = keys whose handler started a message older than one that had already started. KeysOverlap = keys with two handlers at once.
    public (int Lost, int Again, int KeysBack, int KeysOverlap, int[] LostSeqs) Analyse(int upTo)
    {
        var events = Events.Where(e => e.Seq < upTo).ToList();
        var done = events.Where(e => e.Kind == "done").Select(e => e.Seq).ToHashSet();
        int[] lost = [.. Enumerable.Range(0, upTo).Where(i => !done.Contains(i))];
        var again = events.Where(e => e.Kind == "start").GroupBy(e => e.Seq).Sum(g => g.Count() - 1);
        int back = 0, overlap = 0;
        foreach (var key in events.GroupBy(e => e.Key))
        {
            var highest = -1; bool goesBack = false, overlaps = false;
            var open = new HashSet<(int, int)>();
            foreach (var e in key)
            {
                if (e.Kind == "start")
                {
                    goesBack |= e.Seq < highest;
                    highest = Math.Max(highest, e.Seq);
                    overlaps |= open.Any(o => !Children[o.Item1].Killed);
                    open.Add((e.Process, e.Seq));
                }
                else open.Remove((e.Process, e.Seq));
            }
            if (goesBack) back++;
            if (overlaps) overlap++;
        }
        return (lost.Length, again, back, overlap, lost);
    }

    public void Result(string text) => output.WriteLine($"RESULT {name}: {text}");
    public string LogLines => string.Join(" | ", Children.SelectMany(c => c.Log.Where(l => l.StartsWith("kflog")).Select(l => $"p{c.Id} {l[6..]}")).GroupBy(l => l).Select(g => $"{g.Key} x{g.Count()}"));

    public ValueTask DisposeAsync() { foreach (var c in Children) c.Dispose(); return ValueTask.CompletedTask; }
}

public sealed class Child : IDisposable
{
    readonly Process _p;
    readonly ConcurrentQueue<Ev> _events = new();
    public ConcurrentQueue<string> Log { get; } = new();
    public int Id { get; }
    public bool Killed { get; private set; }
    public int ExitCode => _p.ExitCode;
    public IEnumerable<Ev> Events => _events;

    public Child(int id, Settings s)
    {
        Id = id;
        _p = Process.Start(new ProcessStartInfo("dotnet", ["exec", typeof(Program).Assembly.Location, .. s.ToArgs()])
        { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false })!;
        _p.OutputDataReceived += (_, e) =>
        {
            if (e.Data is null) return;
            var f = e.Data.Split(' ');
            if (f[0] == "#" && f.Length == 7) _events.Enqueue(new(f[1], id, int.Parse(f[2]), long.Parse(f[3]), int.Parse(f[4]), int.Parse(f[5]), long.Parse(f[6])));
            else Log.Enqueue(e.Data);
        };
        _p.ErrorDataReceived += (_, e) => { if (e.Data is not null) Log.Enqueue("stderr " + e.Data); };
        _p.BeginOutputReadLine();
        _p.BeginErrorReadLine();
    }

    public long Signal(string signal)
    {
        if (signal == "KILL") Killed = true;
        var at = DateTime.UtcNow.Ticks;
        using var kill = Process.Start(new ProcessStartInfo("sh", ["-c", $"kill -{signal} {_p.Id}"]) { UseShellExecute = false })!;
        kill.WaitForExit();
        return at;
    }

    // Seconds from the signal to the exit, or null when it is still running at the deadline.
    public async Task<double?> WaitForExitAsync(double seconds, long since = 0)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
        try { await _p.WaitForExitAsync(cts.Token); } catch (OperationCanceledException) { return null; }
        var took = (_p.ExitTime.ToUniversalTime().Ticks - since) / 1e7;
        _p.WaitForExit();
        return took;
    }

    public async Task<Ev> WaitForAsync(Func<Ev, bool> match, int seconds)
    {
        var clock = Stopwatch.StartNew();
        while (clock.Elapsed.TotalSeconds < seconds)
        {
            if (_events.FirstOrDefault(match) is { } e) return e;
            await Task.Delay(20);
        }
        throw new TimeoutException($"process {Id}: event not seen; {_events.Count} events; log: {string.Join(" | ", Log.Take(40))}");
    }

    public void Dispose() { if (!_p.HasExited) _p.Kill(); _p.Dispose(); }
}
