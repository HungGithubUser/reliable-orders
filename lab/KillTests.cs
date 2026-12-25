using Confluent.Kafka;

namespace KafkaGaps;

// Three consumers with one partition each, a message per partition every 0.2 s. One gets SIGKILL, and a replacement starts at once.
// How long do the two other partitions stand still? Control: the same kill without a replacement. Default session timeout, 45 s.
public class KillTests(Broker broker, ITestOutputHelper output) : IClassFixture<Broker>
{
    [Theory, InlineData("default", true), InlineData("cooperative", true), InlineData("default", false), InlineData("cooperative", false)]
    public async Task Kill(string assignor, bool replace)
    {
        var lines = await Task.WhenAll(Enumerable.Range(1, 3).Select(run => One(assignor, replace, run)));
        foreach (var l in lines) output.WriteLine(l);
    }

    async Task<string> One(string assignor, bool replace, int run)
    {
        var topic = $"kill-{assignor}-{replace}-{run}"; await broker.Create(topic, 3);
        Child Start(int n) => new($"C{n}", broker.Boot, topic, "g-" + topic, assignor, "0", "rev", "log");
        var all = Enumerable.Range(1, 3).Select(Start).ToList();
        using var stop = new CancellationTokenSource();
        var writer = Task.Run(async () =>
        {
            using var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = broker.Boot, LingerMs = 0 }).Build();
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(200));
            try { while (await timer.WaitForNextTickAsync(stop.Token)) for (var i = 0; i < 3; i++) p.Produce(new TopicPartition(topic, i), new() { Value = "x" }); }
            catch (OperationCanceledException) { }
        });
        try
        {
            // settled: for 8 s each consumer has had exactly one partition
            bool Settled()
            {
                var from = DateTime.UtcNow.AddSeconds(-8);
                var own = all.Select(c => c.Handled.Where(h => h.At > from).ToList()).ToList();
                return own.All(h => h.Count >= 30 && h.Select(x => x.P).Distinct().Count() == 1) && own.Select(h => h[0].P).Distinct().Count() == 3;
            }
            Assert.True(await Child.Until(Settled, 90), "the group did not settle");
            var victim = all.Single(c => c.Handled[^1].P == 0);
            var t0 = DateTime.UtcNow; victim.Signal(9);
            if (replace) all.Add(Start(4));
            await Task.Delay(TimeSpan.FromSeconds(80));
            var end = DateTime.UtcNow;
            var handled = all.SelectMany(c => c.Handled.Select(h => (h.At, h.P, h.O, c.Name))).OrderBy(h => h.At).ToList();

            // the longest time without a new message on a partition, and when it began
            (double Gap, double Began) Longest(int partition, DateTime from, DateTime to)
            {
                var max = -1L; var prev = from; (double Gap, double Began) best = (0, 0);
                void Step(DateTime at) { var g = (at - prev).TotalSeconds; if (g > best.Gap) best = (g, (prev - t0).TotalSeconds); prev = at; }
                foreach (var h in handled.Where(h => h.P == partition))
                {
                    if (h.O <= max) continue;
                    max = h.O; if (h.At > from && h.At < to) Step(h.At);
                }
                Step(to); return best;
            }
            string Show(int p, DateTime from, DateTime to) { var (g, b) = Longest(p, from, to); return $"{g:0.00} s (began at {b:+0.0;-0.0})"; }
            var before = $"{Longest(1, t0.AddSeconds(-7), t0).Gap:0.00} / {Longest(2, t0.AddSeconds(-7), t0).Gap:0.00} s";
            var twice = handled.GroupBy(h => (h.P, h.O)).Count(g => g.Count() > 1);
            return $"KILL {assignor}, replacement {(replace ? "yes" : "no")}, run {run}: longest gap on the healthy partitions {Show(1, t0.AddSeconds(-1), end)} and {Show(2, t0.AddSeconds(-1), end)}; before the kill {before}; on the dead one's partition {Show(0, t0.AddSeconds(-1), end)}; handled twice {twice} | "
                + string.Join(" | ", all.Select(c => $"{c.Name}{(c == victim ? " (killed)" : "")}: " + string.Join("; ", c.Notes.Where(n => n.At > t0.AddSeconds(-1)).Select(n => $"{(n.At - t0).TotalSeconds:+0.0;-0.0} {n.Text}"))));
        }
        finally { stop.Cancel(); await writer; foreach (var c in all) c.End(); }
    }
}
