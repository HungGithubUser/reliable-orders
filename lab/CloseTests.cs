using Confluent.Kafka;

namespace KafkaGaps;

// SIGTERM comes 1 s into a handler of 14 s, and a new instance starts 0.5 s later, so its rebalance falls in the stop.
// Flag moved: all messages are in partition 0, the one that CooperativeSticky gives to the new instance.
// Does Close() return, and does the last message run again? Six stops side by side, each with its own topic and group.
// The consumers share two CPUs with four busy loops, so that their threads often have to wait: a hang here is a race.
public abstract class CloseBase(Broker broker, ITestOutputHelper output)
{
    const int Messages = 30;

    protected async Task Stops(string assignor, string flags, int waves)
    {
        var lines = new List<(string Text, bool Closed, string Again, bool JoinedInTime)>();
        var busy = Enumerable.Range(0, 4).Select(i => System.Diagnostics.Process.Start("taskset", ["-c", $"{i % 2}", "sh", "-c", "while :; do :; done"])).ToList();
        try { for (var w = 0; w < waves; w++) lines.AddRange(await Task.WhenAll(Enumerable.Range(1 + 6 * w, 6).Select(run => Stop(assignor, flags, run)))); }
        finally { foreach (var b in busy) b.Kill(); }
        foreach (var l in lines) output.WriteLine(l.Text);
        var hung = lines.Count(l => !l.Closed);
        output.WriteLine($"CLOSE-TOTAL {assignor} [{flags}]: Close() did not return in {hung} of {lines.Count}; last message ran again: {string.Join(" ", lines.Select(l => l.Again))}");
        Assert.All(lines, l => Assert.True(l.JoinedInTime, l.Text));   // the case itself must have happened
    }

    async Task<(string Text, bool Closed, string Again, bool JoinedInTime)> Stop(string assignor, string flags, int run)
    {
        var topic = $"close-{assignor}-{flags.Replace(' ', '-')}-{run}"; var group = "g-" + topic; string[] f = [.. flags.Split(' '), $"cpu{run % 2}"];
        await broker.Create(topic, 3);
        using (var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = broker.Boot }).Build())
            for (var i = 0; i < Messages; i++) await p.ProduceAsync(new TopicPartition(topic, f.Contains("moved") ? 0 : i % 3), new() { Key = $"order-{i}", Value = i.ToString() });
        var a = new Child("A", [broker.Boot, topic, group, assignor, "14000", .. f]); Child? b = null;
        try
        {
            if (!await Child.Until(() => a.Handled.Count > 0, 60)) return ($"CLOSE {assignor} [{flags}] run {run}: A handled nothing", false, "?", false);
            await Task.Delay(1000);
            var t0 = DateTime.UtcNow; a.Signal(15);
            await Task.Delay(500);
            b = new Child("B", [broker.Boot, topic, group, assignor, "50", .. f]);   // the same program, with a fast handler
            await Task.Delay(9000);
            var state = await broker.Group(group);                                     // A is still in its handler
            var exited = await a.Exited(60 - (DateTime.UtcNow - t0).TotalSeconds);
            if (!exited) { a.Signal(9); await a.Exited(5); }
            var took = (DateTime.UtcNow - t0).TotalSeconds; var closed = a.When("closed") != null;
            var last = a.Handled.OrderBy(h => h.At).Last(); var again = "not looked";
            if (exited)
            {
                var all = await Child.Until(() => a.Handled.Concat(b.Handled).Select(h => (h.P, h.O)).Distinct().Count() == Messages, 60);
                again = !all ? "unknown" : b.Handled.Any(h => h.P == last.P && h.O == last.O) ? "yes" : "no";
            }
            var joined = b.When("started") < a.When("loop ended");
            string Notes(Child c) => $"{c.Name}: " + string.Join("; ", c.Notes.Select(n => $"{(n.At - t0).TotalSeconds:+0.0;-0.0} {n.Text}"));
            return ($"CLOSE {assignor} [{flags}] run {run}: closed {(closed ? "yes" : "NO")}, process {(exited ? "ended" : "killed")} after {took:0.0} s | group at +9.5 s: {state} | last message {last.P}:{last.O}, ran again: {again} | {Notes(a)} | {Notes(b)}", closed, again, joined == true);
        }
        finally { a.End(); b?.End(); }
    }
}

public class CloseDefaultTests(Broker broker, ITestOutputHelper output) : CloseBase(broker, output), IClassFixture<Broker>
{
    [Theory, InlineData("log rev", 3), InlineData("log rev commit", 3), InlineData("log commit", 1)]
    public Task Default(string flags, int waves) => Stops("default", flags, waves);
}

public class CloseCooperativeTests(Broker broker, ITestOutputHelper output) : CloseBase(broker, output), IClassFixture<Broker>
{
    [Theory, InlineData("log rev", 3), InlineData("log rev commit", 3), InlineData("log commit", 1), InlineData("log rev commit moved", 2)]
    public Task Cooperative(string flags, int waves) => Stops("cooperative", flags, waves);
}
