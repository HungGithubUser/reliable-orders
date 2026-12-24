using Xunit.Abstractions;

namespace D11.KafkaFlowTests;

// Question 2. 4 partitions, 100 keys, 10 workers. A runs; B joins 8 s after A's first message. Nobody is killed.
// Fast: 12,000 messages of 5 to 50 ms. Slow: 2,000 messages of 500 ms, so 100 buffered messages are 50 s of work for a worker.
// Loaded = all messages are in the topic before A starts; one fetch can then return a whole partition, so A reads partition after partition.
// Live = they arrive in 20 lots of 100 while A runs, so A's buffers hold messages of all four partitions.
// When everything is quiet, 100 new messages (one per key) arrive while A and B still run, as in a topic that stays in use. Then A and B stop,
// 100 more arrive, and a fresh consumer C reads: it shows whether anything lost comes back after a restart.
public abstract class RebalanceTests(KafkaFixture kafka, ITestOutputHelper output)
{
    // Prints the error of every case: Task.WhenAll only shows the first one.
    protected async Task<(int Lost, int Again, int KeysBack, int KeysOverlap)> RunAsync(string name, Func<Settings, Settings> change, bool slow, bool join = true, bool live = false)
    {
        try { return await RunCaseAsync(name, change, slow, join, live); }
        catch (Exception e) { output.WriteLine($"RESULT rebalance {name}: FAILED {e.GetType().Name} {e.Message.ReplaceLineEndings(" ")}"); throw; }
    }

    async Task<(int Lost, int Again, int KeysBack, int KeysOverlap)> RunCaseAsync(string name, Func<Settings, Settings> change, bool slow, bool join, bool live)
    {
        var messages = slow ? 2000 : 12000;
        await using var c = new Case(kafka, output, "rebalance " + name, partitions: 4);
        await c.CreateAsync(live ? 100 : messages);
        var s = change(slow ? c.Settings with { MinMs = 500, MaxMs = 500 } : c.Settings);
        var a = c.Start(s);
        await a.WaitForAsync(e => e.Kind == "start", 90);
        var sinceStart = System.Diagnostics.Stopwatch.StartNew();
        while (c.Total < messages) { c.Produce(100); await Task.Delay(100); }
        await Task.Delay(TimeSpan.FromSeconds(Math.Max(0, 8 - sinceStart.Elapsed.TotalSeconds)));
        var startedBefore = a.Events.Where(e => e.Kind == "start").GroupBy(e => e.Partition).ToDictionary(g => g.Key, g => g.Count());
        var joined = DateTime.UtcNow.Ticks;
        Child? b = null;
        var bFirst = double.NaN;
        if (join)
        {
            b = c.Start(s);
            bFirst = ((await b.WaitForAsync(e => e.Kind == "start", 120)).Ticks - joined) / 1e7;
        }
        var quiet = await c.SettleAsync(240);
        var doneOffsets = c.Of("done").Select(e => (e.Partition, e.Offset)).ToHashSet();
        var produced = c.Produced;
        int openBelow = 0, openAbove = 0;                 // not handled yet, below and above the committed offset
        for (var p = 0; p < 4; p++)
            for (var o = 0L; o < produced[p]; o++)
                if (!doneOffsets.Contains((p, o))) { if (o < quiet[p]) openBelow++; else openAbove++; }
        c.Produce(100);
        var later = await c.SettleNewAsync(messages, 120);
        foreach (var p in c.Children) p.Signal("TERM");
        foreach (var p in c.Children) Assert.NotNull(await p.WaitForExitAsync(60));

        c.Produce(100);
        var fresh = c.Start(s);
        await fresh.WaitForAsync(e => e.Kind == "start", 90);
        await c.SettleNewAsync(messages + 100, 120);
        var oldInFresh = fresh.Events.Count(e => e.Kind == "start" && e.Seq < messages);

        var (lost, again, back, overlap, lostSeqs) = c.Analyse(messages);
        var aStarts = a.Events.Where(e => e.Kind == "start").ToList();
        var bPartitions = b is null ? [] : b.Events.Select(e => e.Partition).Distinct().Order().ToArray();
        c.Result($"lost={lost}, handled again={again}, keys that went back={back}, keys overlapping={overlap}, of {messages}; " +
                 $"A started before the join [{string.Join(",", Enumerable.Range(0, 4).Select(p => startedBefore.GetValueOrDefault(p)))}]; A started {aStarts.Count}, B started {b?.Events.Count(e => e.Kind == "start")} on partitions [{string.Join(",", bPartitions)}], first {bFirst:F1} s after its launch; " +
                 $"lost per partition [{string.Join(",", Enumerable.Range(0, 4).Select(p => lostSeqs.Count(i => i % Case.Keys % 4 == p)))}]; old messages seen by a fresh consumer={oldInFresh}; quiet: committed [{string.Join(",", quiet)}], not handled below it={openBelow}, above it={openAbove}; after 100 more: committed [{string.Join(",", later)}]; log: {c.LogLines}");
        if (join) Assert.NotEmpty(bPartitions);
        if (s.Engine == "kafkaflow")
        {
            if (s.Cooperative) Assert.DoesNotContain(bPartitions, p => lostSeqs.Any(i => i % Case.Keys % 4 == p));   // lost only where A kept the partition
            Assert.Equal(0, oldInFresh);
            Assert.Equal(produced.Select(p => p + 25), later);
        }
        return (lost, again, back, overlap);
    }
}

public sealed class RebalanceDefaultTests(KafkaFixture kafka, ITestOutputHelper output) : RebalanceTests(kafka, output), IClassFixture<KafkaFixture>
{
    // The cases of one class run side by side: handlers only sleep.
    [Fact]
    public async Task Default_assignor()
    {
        var fast = RunAsync("default fast", s => s, slow: false);
        var slow = RunAsync("default slow", s => s, slow: true);
        var naive = RunAsync("control-naive fast", s => s with { Engine = "naive" }, slow: false);
        await Task.WhenAll(fast, slow, naive);
        Assert.Equal((0, 0, 0, 0), await fast);
        Assert.Equal(0, (await slow).Lost);
        Assert.True((await slow).Again > 0);               // predicted 1 to 40: see the printed number
        Assert.True((await naive).Again > 0);
    }
}

public sealed class RebalanceCooperativeTests(KafkaFixture kafka, ITestOutputHelper output) : RebalanceTests(kafka, output), IClassFixture<KafkaFixture>
{
    [Fact]
    public async Task Cooperative_sticky()
    {
        var fast = RunAsync("cooperative fast", s => s with { Cooperative = true }, slow: false);
        var loaded = RunAsync("cooperative slow loaded", s => s with { Cooperative = true }, slow: true);
        var slow = RunAsync("cooperative slow live", s => s with { Cooperative = true }, slow: true, live: true);
        var alone = RunAsync("control-no-join cooperative slow", s => s with { Cooperative = true }, slow: true, join: false, live: true);
        var small = RunAsync("control-buffer-10 cooperative slow", s => s with { Cooperative = true, Buffer = 10 }, slow: true, live: true);
        // The same case with only the stop timeout raised, and the same case without KafkaFlow (checks our own harness and the client).
        var patient = RunAsync("control-stop-timeout-120 cooperative slow", s => s with { Cooperative = true, WorkerStopSeconds = 120 }, slow: true, live: true);
        var naive = RunAsync("control-naive cooperative slow", s => s with { Cooperative = true, Engine = "naive" }, slow: true, live: true);
        await Task.WhenAll(fast, loaded, slow, alone, small, patient, naive);
        Assert.Equal((0, 0, 0, 0), await patient);
        Assert.Equal(0, (await naive).Lost);
        Assert.Equal((0, 0, 0, 0), await fast);
        Assert.Equal((0, 0, 0, 0), await alone);
        Assert.Equal((0, 0, 0, 0), await small);
        Assert.True((await slow).Lost > 0);                // predicted 150 to 250: see the printed number
    }
}
