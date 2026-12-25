// Stops a simple consumer loop while a second instance joins the group.
// usage: r6 run <variant> <scenario> <handler> <run>
// variant: plain*, see Plain.cs.
// scenario: quiet = the next instance starts after the exit. join = it starts 0.5 s after SIGTERM. before = it starts <run> seconds before SIGTERM. nostop = it joins, nobody stops. flow = the same, but the messages arrive one round per 100 ms, so all partitions are busy at the handover.
// The stop comes 1.5 s (fast: 3 s) after the first finished message. With EARLY=1 it comes 3 s after the first start: no message is finished and nothing is committed yet.
// handler: slow = 4 to 8 s, long = 9 to 12 s, vlong = 20 to 24 s, stuck = 90 s, fast = 20 to 100 ms, in the first instance. The second one: 20 to 100 ms. Handlers do not look at the token.
using System.Diagnostics; using System.Globalization; using System.Runtime.InteropServices;
using Confluent.Kafka; using Confluent.Kafka.Admin;
var early = Environment.GetEnvironmentVariable("EARLY") == "1";
const string Boot = "r6-kafka:9092";
[DllImport("libc")] static extern int kill(int pid, int sig);
if (args[0] == "child")
{
    var (variant, topic, first) = (args[1], args[2], args[3] == "1"); var ms = !first ? (20, 100) : args[4] switch { "slow" => (4000, 8000), "long" => (9000, 12000), "vlong" => (20000, 24000), "stuck" => (90000, 90001), _ => (20, 100) };
    void Out(string s) { lock (Console.Out) { Console.WriteLine($"{DateTime.UtcNow.Ticks} {s}"); Console.Out.Flush(); } }
    using var stop = new CancellationTokenSource(); using var term = PosixSignalRegistration.Create(PosixSignal.SIGTERM, s => { s.Cancel = true; stop.Cancel(); });
    var config = new ConsumerConfig { BootstrapServers = Boot, GroupId = "g-" + topic, AutoOffsetReset = AutoOffsetReset.Earliest };   // session timeout: the default, 45 s
    if (Environment.GetEnvironmentVariable("DEBUG_KAFKA") is { Length: > 0 } d) config.Debug = d;
    async Task Handle(ConsumeResult<string, string> r, CancellationToken _)
    {
        var id = $"{r.Partition.Value} {r.Offset.Value} {r.Message.Key} {r.Message.Value}"; Out("S " + id);
        await Task.Delay(Random.Shared.Next(ms.Item1, ms.Item2)); Out("E " + id);
    }
    var t = variant switch
    {
        _ when variant.StartsWith("plain") => Plain.Run(variant, config, topic, Handle, Out, stop.Token), _ => throw new(variant),
    };
    try { await t; Out("# returned"); } catch (Exception e) { Out($"# returned with {e.GetType().Name}: {e.Message}"); }
    return 0;
}
{
    var (variant, scenario, handler, run) = (args[1], args[2], args[3], int.Parse(args[4])); var name = $"{variant} {scenario} {handler} {run}";
    var topic = $"r6-{variant}-{scenario}-{handler}-{run}-{DateTime.UtcNow:HHmmss}"; int keys = 60, each = handler == "fast" ? 200 : 3, total = keys * each;
    using (var a = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Boot }).Build()) { await a.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 3, ReplicationFactor = 1 }]); await Task.Delay(1000); }
    using (var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Boot, EnableIdempotence = true }).Build())
        if (scenario != "flow") for (var v = 1; v <= each; v++) await Task.WhenAll(Enumerable.Range(0, keys).Select(k => p.ProduceAsync(topic, new() { Key = $"k{k}", Value = v.ToString() })));
    var flow = scenario != "flow" ? Task.CompletedTask : Task.Run(async () =>
    {
        using var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Boot, EnableIdempotence = true }).Build();
        for (var v = 1; v <= each; v++) { await Task.WhenAll(Enumerable.Range(0, keys).Select(k => p.ProduceAsync(topic, new() { Key = $"k{k}", Value = v.ToString() }))); await Task.Delay(100); }
    });
    var gate = new object(); var ends = new List<(long at, string id, string key, int v, int inst)>(); var starts = new List<(long at, string id, string key, int inst)>(); var notes = new List<(long at, string s)>(); long returned = 0;
    Process Start(int inst)
    {
        var si = new ProcessStartInfo(Environment.ProcessPath!) { RedirectStandardOutput = true }; foreach (var x in new[] { "child", variant, topic, inst.ToString(), handler }) si.ArgumentList.Add(x);
        var c = Process.Start(si)!; c.OutputDataReceived += (_, e) =>
        {
            if (e.Data is not { } l) return; var x = l.Split(' '); var at = long.Parse(x[0], CultureInfo.InvariantCulture);
            lock (gate) switch (x[1])
            {
                case "#": notes.Add((at, $"instance {inst}: {string.Join(' ', x[2..])}")); if (inst == 1 && x[2] == "returned") returned = at; break;
                case "S": starts.Add((at, x[2] + "/" + x[3], x[4], inst)); break;
                case "E": ends.Add((at, x[2] + "/" + x[3], x[4], int.Parse(x[5]), inst)); break;
            }
        }; c.BeginOutputReadLine(); return c;
    }
    void Note(string s) { lock (gate) notes.Add((DateTime.UtcNow.Ticks, "test: " + s)); }
    var one = Start(1); Process? two = null; while (true) { lock (gate) if ((early ? starts.Count : ends.Count) > 0) break; await Task.Delay(20); }
    await Task.Delay(early || handler == "fast" ? 3000 : 1500); long sig = 0; var killed = false; double exitAfter = 0;
    if (scenario is "before" or "nostop" or "flow") { Note("instance 2 starts"); two = Start(2); }
    if (scenario == "before") await Task.Delay(run * 1000);
    if (scenario is not ("nostop" or "flow"))
    {
        sig = DateTime.UtcNow.Ticks; Note("SIGTERM to instance 1"); kill(one.Id, 15); var exit = one.WaitForExitAsync();
        if (scenario == "join") { await Task.Delay(500); Note("instance 2 starts"); two = Start(2); }
        if (await Task.WhenAny(exit, Task.Delay(60000)) != exit) { killed = true; Note("instance 1 still runs after 60 s, SIGKILL"); kill(one.Id, 9); }
        await exit; exitAfter = TimeSpan.FromTicks(DateTime.UtcNow.Ticks - sig).TotalSeconds; await Task.Delay(200); two ??= Start(2);
    }
    var wait = Stopwatch.StartNew(); var seen = -1;
    while (wait.Elapsed.TotalSeconds < (killed ? 100 : 60)) { await Task.Delay(200); lock (gate) { if (ends.Count != seen) { seen = ends.Count; wait.Restart(); } if (ends.Select(e => e.id).Distinct().Count() == total && wait.Elapsed.TotalSeconds > 3) break; } }
    foreach (var p in new[] { one, two! }) if (!p.HasExited) { p.Kill(); await p.WaitForExitAsync(); }
    lock (gate)
    {
        var lost = total - ends.Select(e => e.id).Distinct().Count(); var twice = ends.GroupBy(e => e.id).Count(g => g.Count() > 1);
        var late = 0; var top = new Dictionary<string, int>(); var done = new HashSet<string>(); foreach (var e in ends.OrderBy(e => e.at)) { if (done.Add(e.id) && e.v < top.GetValueOrDefault(e.key)) late++; top[e.key] = Math.Max(top.GetValueOrDefault(e.key), e.v); }
        // Overlap: a key's handler starts in one instance while the same key runs in the other.
        var overlap = starts.Count(s => ends.Any(e => e.key == s.key && e.inst != s.inst && e.at > s.at && starts.Any(b => b.id == e.id && b.inst == e.inst && b.at < s.at)));
        var lastEnd = ends.Where(e => e.inst == 1).Select(e => e.at).DefaultIfEmpty(0).Max(); var from = Math.Max(lastEnd, sig);
        if (scenario == "flow") Console.WriteLine($"keys handled by both instances: {ends.GroupBy(e => e.key).Count(g => g.Select(e => e.inst).Distinct().Count() == 2)}");
        foreach (var n in notes.OrderBy(n => n.at)) Console.WriteLine($"{new DateTime(n.at):HH:mm:ss.f} {n.s}");
        if (sig > 0) Console.WriteLine($"{new DateTime(lastEnd):HH:mm:ss.f} last handler of instance 1 done; running at SIGTERM: {starts.Count(s => s.inst == 1 && s.at < sig) - ends.Count(e => e.inst == 1 && e.at < sig)}");
        var close = sig == 0 ? "-" : returned > 0 ? $"{TimeSpan.FromTicks(returned - from).TotalSeconds:0.0} s" : "DID NOT RETURN";
        Console.WriteLine($"RESULT {name}: drain {(sig == 0 ? 0 : TimeSpan.FromTicks(from - sig).TotalSeconds):0.0} s, Close {close}, exit after {exitAfter:0.0} s{(killed ? " (killed)" : "")}, lost {lost} of {total}, twice {twice}, out of order {late}, overlap {overlap}, by instance 2: {ends.Count(e => e.inst == 2)}");
    }
    return 0;
}
