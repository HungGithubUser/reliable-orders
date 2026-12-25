using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace KafkaShutdown.Tests;

/// <summary>
/// A Confluent.Kafka consumer in a .NET 10 Generic Host BackgroundService (Program.cs, ShutdownWorker) during a
/// Kubernetes-style shutdown: SIGTERM, then SIGKILL after a grace period, as `docker stop -t N` does. The consumer runs
/// in a child process (this assembly, started with "dotnet exec"); the test sends the signals with the shell's kill.
/// Every message takes 10 s in the handler, which ignores the stopping token. SIGTERM arrives 3 s into message 0.
///  1. Grace 40 s (longer than the handler): does the token cancel, does the handler finish, is offset 1 committed,
///     and where does a restarted consumer start? For auto-commit, StoreOffset after the handler, and Commit after it.
///  2. Grace 5 s (SIGKILL 5 s after SIGTERM, shorter than the handler): where does the restarted consumer start, and
///     how long does it wait for its partition?
///  3. Close() in finally versus only Dispose (using): how long until a second consumer in the group gets the
///     partition, and which offset does it start at?
/// Each class is its own xunit collection with its own broker, so the three run in parallel; the modes inside a test
/// run in parallel on their own topic and group.
/// </summary>
public abstract class KafkaConsumerShutdownTests(ITestOutputHelper output) : IAsyncLifetime
{
    public sealed class GraceLongerThanHandler(ITestOutputHelper output) : KafkaConsumerShutdownTests(output)
    {
        [Fact]
        public Task Sigterm_mid_message_the_handler_finishes_and_its_offset_is_committed() =>
            Task.WhenAll(new[] { "auto", "store", "commit" }.Select(m => GracefulAsync(m)));
    }

    public sealed class GraceShorterThanHandler(ITestOutputHelper output) : KafkaConsumerShutdownTests(output)
    {
        [Fact]
        public Task Sigkill_5s_after_sigterm_kills_the_handler() =>
            Task.WhenAll(new[] { "auto", "store", "commit" }.Select(m => KilledAsync(m)));
    }

    public sealed class CloseOrNot(ITestOutputHelper output) : KafkaConsumerShutdownTests(output)
    {
        [Fact]
        public Task A_second_consumer_gets_the_partition_at_once_only_after_Close() =>
            Task.WhenAll(StandbyAsync("store", close: true), StandbyAsync("store", close: false), StandbyAsync("commit", close: false));
    }

    const int HandlerSeconds = 10;
    const int MessageCount = 3;
    static readonly TimeSpan IntoHandler = TimeSpan.FromSeconds(3);  // SIGTERM 3 s after "start 0"

    private KafkaContainer _kafka = null!;
    private readonly long _start = Stopwatch.GetTimestamp();
    private readonly object _log = new();
    double Now => At(Stopwatch.GetTimestamp());
    double At(long timestamp) => Stopwatch.GetElapsedTime(_start, timestamp).TotalSeconds;
    string Bootstrap => _kafka.GetBootstrapAddress();

    public async Task InitializeAsync()
    {
        Diag.Start();
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
    }

    public async Task DisposeAsync()
    {
        DumpDiag();
        await _kafka.DisposeAsync();
    }

    // 1. SIGTERM, then a 40 s grace period: the handler has 7 s left, the default ShutdownTimeout is 30 s.
    async Task GracefulAsync(string mode)
    {
        var label = $"Grace40 {mode}";
        var (topic, group) = await TopicAsync(label);
        using var a = Child.Start(this, label + " A", Args(topic, group, mode, close: true));
        await a.WaitForAsync(l => l == "start 0", 90);
        await Task.Delay(IntoHandler);
        var term = a.Signal("TERM");
        var killed = !await a.WaitForExitAsync(40);
        if (killed) a.Signal("KILL");
        await a.WaitForExitAsync(10);
        var committed = Committed(topic, group);

        using var r = Child.Start(this, label + " restart", Args(topic, group, mode, close: true));
        var restartStart = await r.WaitForAsync(l => l.StartsWith("start "), 90);
        r.Signal("KILL");
        await r.WaitForExitAsync(10);

        var children = new[] { a, r };
        Log($"{label}: A {a.Header}; SIGTERM 3 s into message 0; handler {HandlerSeconds} s ignores the token; Close in finally");
        a.LogEvents(term);
        Log($"{label}: A exit code {a.ExitCode}, {(killed ? "SIGKILL needed after 40 s" : "exited by itself")}; committed offset after A exited: {Show(committed)}");
        Log($"{label}: restart first message: {restartStart.Line} ({restartStart.At - r.Spawned:F1} s after spawn); starts per offset {Counts(children, "start")}; done per offset {Counts(children, "done")}");

        Assert.Equal("30", a.First("shutdown-timeout").Split(' ')[1]);          // HostOptions.ShutdownTimeout default
        Assert.False(killed);
        Assert.Equal(0, a.ExitCode);
        Assert.InRange(a.At("token-cancelled") - term, 0, 1);                    // the token cancels at SIGTERM
        // The handler ran its full 10 s, although SIGTERM came in the middle. Not measured from SIGTERM: on a busy machine
        // the test reads "start 0" late (up to 2 s in CI), and SIGTERM is then that much later than 3 s into the handler.
        Assert.InRange(a.At("done 0") - a.At("start 0"), HandlerSeconds - 0.1, HandlerSeconds + 1);
        Assert.InRange(term, a.At("start 0") + IntoHandler.TotalSeconds - 0.1, a.At("done 0") - 1);
        Assert.True(a.At("close-done") >= a.At("done 0"));
        Assert.Equal(1, committed);
        Assert.Equal("start 1", restartStart.Line);                              // message 0 is not processed again
        Assert.Equal(1, children.Sum(c => c.Count("start 0")));
        Assert.Equal(1, children.Sum(c => c.Count("done 0")));
    }

    // 2. SIGTERM, then SIGKILL 5 s later (terminationGracePeriodSeconds: 5): the handler has 7 s left.
    async Task KilledAsync(string mode)
    {
        var label = $"Grace5 {mode}";
        var (topic, group) = await TopicAsync(label);
        using var a = Child.Start(this, label + " A", Args(topic, group, mode, close: true));
        await a.WaitForAsync(l => l == "start 0", 90);
        await Task.Delay(IntoHandler);
        var term = a.Signal("TERM");
        var exitedBeforeKill = await a.WaitForExitAsync(5);
        var kill = a.Signal("KILL");
        await a.WaitForExitAsync(10);
        var committed = Committed(topic, group);

        using var r = Child.Start(this, label + " restart", Args(topic, group, mode, close: true));
        var assigned = await r.WaitForAsync(l => l == "assigned [0]", 120);
        var restartStart = await r.WaitForAsync(l => l.StartsWith("start "), 30);
        await r.WaitForAsync(l => l.StartsWith("done "), 30);
        r.Signal("KILL");
        await r.WaitForExitAsync(10);

        var children = new[] { a, r };
        Log($"{label}: A {a.Header}; SIGTERM 3 s into message 0, SIGKILL 5 s after SIGTERM; Close in finally");
        a.LogEvents(term);
        Log($"{label}: A exit code {a.ExitCode}; committed offset after the SIGKILL: {Show(committed)}");
        Log($"{label}: restart spawned {r.Spawned - kill:F1} s after the SIGKILL, assigned [0] {assigned.At - r.Spawned:F1} s after spawn ({assigned.At - kill:F1} s after the SIGKILL)");
        Log($"{label}: restart first message: {restartStart.Line}; starts per offset {Counts(children, "start")}; done per offset {Counts(children, "done")}");

        Assert.False(exitedBeforeKill);
        Assert.Equal(137, a.ExitCode);                                           // 128 + SIGKILL
        Assert.InRange(a.At("token-cancelled") - term, 0, 1);
        Assert.Equal(0, a.Count("done 0"));                                      // the handler never finished
        Assert.Equal(0, a.Count("close-start"));                                 // finally never ran
        if (mode == "auto")
        {
            // The offset of message 0 was stored when Consume returned it and auto-committed within 5 s:
            // the restart skips it. Message 0 never completes.
            Assert.Equal(1, committed);
            Assert.Equal("start 1", restartStart.Line);
            Assert.Equal(0, children.Sum(c => c.Count("done 0")));
        }
        else
        {
            Assert.Equal(Offset.Unset.Value, committed);
            Assert.Equal("start 0", restartStart.Line);                          // message 0 is processed again
            Assert.Equal(2, children.Sum(c => c.Count("start 0")));
            Assert.Equal(1, children.Sum(c => c.Count("done 0")));
        }
    }

    // 3. SIGTERM with a 40 s grace period and a second consumer (b-standby, in this process) in the group.
    async Task StandbyAsync(string mode, bool close)
    {
        var label = $"Standby {mode} {(close ? "Close" : "no-Close")}";
        var (topic, group) = await TopicAsync(label);
        using var a = Child.Start(this, label + " A", Args(topic, group, mode, close));
        await a.WaitForAsync(l => l == "assigned [0]", 90);

        using var stop = new CancellationTokenSource();
        var b = new Standby();
        var standby = Task.Run(() => b.Run(Bootstrap, topic, group, () => Now, stop.Token));
        await WaitUntilAsync(() => b.Assignments.Count >= 1, 30);                 // B joined and owns nothing
        await WaitUntilAsync(() => a.Count("assigned [0]") >= 2, 30);             // the eager rebalance gave [0] back to A
        await ProduceAsync(topic);

        await a.WaitForAsync(l => l == "start 0", 30);
        await Task.Delay(IntoHandler);
        var term = a.Signal("TERM");
        var killed = !await a.WaitForExitAsync(40);
        if (killed) a.Signal("KILL");
        await a.WaitForExitAsync(10);
        var exit = a.ExitedAt;
        var committed = Committed(topic, group);
        await WaitUntilAsync(() => b.First is not null, 90);
        stop.Cancel();
        await standby;

        var got = b.Assignments.First(x => x.Partitions.Length > 0).At;
        Log($"{label}: A {a.Header}; SIGTERM 3 s into message 0; B = b-standby, librdkafka defaults");
        a.LogEvents(term);
        Log($"{label}: A exit code {a.ExitCode}, exited {exit - term:F1} s after SIGTERM; committed offset after exit: {Show(committed)}");
        Log($"{label}: B assigned [0] {got - exit:F1} s after A exited; B's first message offset {b.First!.Value.Offset} at +{b.First.Value.At - exit:F1} s; B assignments {string.Join(" ", b.Assignments.Select(x => $"[{string.Join(",", x.Partitions)}]@{x.At - exit:+0.0;-0.0}"))}");

        Assert.False(killed);
        Assert.Equal(close ? 1 : 0, a.Count("close-done"));
        Assert.Equal(close ? 0 : 1, a.Count("dispose-without-close"));
        if (close)
        {
            Assert.InRange(got - exit, 0, 10);                                   // the group rebalanced at once
            Assert.Equal(1, committed);
            Assert.Equal(1, b.First.Value.Offset);
        }
        else
        {
            Assert.InRange(got - exit, 30, 60);                                  // session.timeout.ms 45000 after the last heartbeat
            if (mode == "commit")
            {
                Assert.Equal(1, committed);
                Assert.Equal(1, b.First.Value.Offset);
            }
            else
            {
                // StoreOffset put offset 1 in memory; Dispose does not commit it. Only an auto-commit tick between
                // StoreOffset and exit would have saved it.
                Assert.InRange(committed, Offset.Unset.Value, 1);
                Assert.Equal(committed == 1 ? 1 : 0, b.First.Value.Offset);
            }
        }
    }

    string[] Args(string topic, string group, string mode, bool close) =>
        ["consume", Bootstrap, topic, group, mode, close.ToString(), HandlerSeconds.ToString()];

    async Task<(string Topic, string Group)> TopicAsync(string label)
    {
        var topic = $"ksd-{label.Replace(' ', '-').ToLowerInvariant()}-{Guid.NewGuid():N}";
        var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
                break;
            }
            catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists)) { break; }
            catch (KafkaException) when (attempt < 5)
            {
                await Task.Delay(TimeSpan.FromSeconds(3));   // "Failed while waiting for controller" on a fresh broker
            }
        }
        Diag.Time("admin dispose", () => { admin.Dispose(); return 0; });
        if (!label.StartsWith("Standby")) await ProduceAsync(topic);
        return (topic, $"g-{Guid.NewGuid():N}");
    }

    async Task ProduceAsync(string topic)
    {
        var producer = Diag.Time("producer build", () => new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Bootstrap }).Build());
        for (var i = 0; i < MessageCount; i++)
            await producer.ProduceAsync(topic, new Message<string, string> { Key = $"order-{i}", Value = "v" });
        Diag.Time("producer dispose", () => { producer.Dispose(); return 0; });
    }

    long Committed(string topic, string group)
    {
        using var reader = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = Bootstrap, GroupId = group }).Build();
        return Diag.Time("Committed", () => reader.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(30))[0].Offset.Value);
    }

    static string Show(long offset) => offset == Offset.Unset.Value ? "none" : offset.ToString();
    static string Counts(Child[] children, string what) =>
        string.Join(", ", Enumerable.Range(0, MessageCount).Select(o => $"{o}:{children.Sum(c => c.Count($"{what} {o}"))}"));

    void Log(string line) { lock (_log) output.WriteLine(line); }

    void DumpDiag() { foreach (var l in Diag.Lines) Log("DIAG " + l); }

    async Task WaitUntilAsync(Func<bool> condition, double seconds)
    {
        var deadline = Now + seconds;
        while (!condition())
        {
            if (Now > deadline) throw new TimeoutException("condition not met");
            await Task.Delay(50);
        }
    }

    /// <summary>The second member of the group, in the test process. It never commits.</summary>
    sealed class Standby
    {
        public readonly ConcurrentQueue<(double At, int[] Partitions)> Assignments = new();
        public (double At, long Offset)? First;

        public void Run(string bootstrap, string topic, string group, Func<double> now, CancellationToken stop)
        {
            using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
                {
                    BootstrapServers = bootstrap,
                    GroupId = group,
                    ClientId = "b-standby",
                    AutoOffsetReset = AutoOffsetReset.Earliest,
                    EnableAutoCommit = false,
                })
                .SetPartitionsAssignedHandler((_, ps) => Assignments.Enqueue((now(), ps.Select(p => p.Partition.Value).ToArray())))
                .SetLogHandler((_, _) => { })
                .Build();
            consumer.Subscribe(topic);
            while (!stop.IsCancellationRequested)
            {
                var r = consumer.Consume(TimeSpan.FromMilliseconds(100));
                if (r is not null && First is null) First = (now(), r.Offset.Value);
            }
            consumer.Close();
        }
    }

    /// <summary>A child process running Program.Main; every stdout line is kept with the time the child wrote it
    /// (Stopwatch timestamps are the same clock in every process of one machine).</summary>
    sealed class Child : IDisposable
    {
        private readonly KafkaConsumerShutdownTests _t;
        private readonly Process _p;
        private readonly string _name;
        private readonly ConcurrentQueue<(double At, string Line)> _lines = new();
        private readonly ConcurrentQueue<string> _stderr = new();
        public double Spawned { get; }
        public double MaxReadDelay { get; private set; }
        public double ExitedAt { get; private set; } = double.NaN;

        private Child(KafkaConsumerShutdownTests t, string name, string[] args)
        {
            _t = t;
            _name = name;
            Spawned = t.Now;
            using var _d = Diag.Scope("child spawn"); _p = Process.Start(new ProcessStartInfo("dotnet", ["exec", typeof(Program).Assembly.Location, .. args])
            {
                RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false
            })!;
            _p.OutputDataReceived += (_, e) =>
            {
                if (e.Data is null) return;
                var space = e.Data.IndexOf(' ');
                var written = t.At(long.Parse(e.Data[..space]));
                MaxReadDelay = Math.Max(MaxReadDelay, t.Now - written);
                _lines.Enqueue((written, e.Data[(space + 1)..]));
            };
            _p.ErrorDataReceived += (_, e) => { if (e.Data is not null) _stderr.Enqueue(e.Data); };
            _p.BeginOutputReadLine();
            _p.BeginErrorReadLine();
        }

        public static Child Start(KafkaConsumerShutdownTests t, string name, string[] args) => new(t, name, args);

        public int ExitCode => _p.ExitCode;
        public string Header => $"{First("shutdown-timeout")}, {First("librdkafka")}, host started (ApplicationStarted) {(At("started") - Spawned):F1} s after spawn, first assignment {(Has("assigned") ? $"{At("assigned") - At("started"):+0.0;-0.0} s after ApplicationStarted" : "none")}";
        public int Count(string line) => _lines.Count(l => l.Line == line);
        public bool Has(string prefix) => _lines.Any(l => l.Line.StartsWith(prefix));
        public string First(string prefix) => _lines.First(l => l.Line.StartsWith(prefix)).Line;
        public double At(string prefix) => _lines.First(l => l.Line.StartsWith(prefix)).At;

        /// <summary>Sends a signal with the shell's kill builtin, like `kill -TERM pid`; returns the time it was sent.</summary>
        public double Signal(string signal)
        {
            if (_p.HasExited) return _t.Now;
            var at = _t.Now;
            using var _d = Diag.Scope("kill"); using var kill = Process.Start(new ProcessStartInfo("sh", ["-c", $"kill -{signal} {_p.Id}"]) { UseShellExecute = false })!;
            kill.WaitForExit();
            _lines.Enqueue((at, $"(test) SIG{signal}"));
            return at;
        }

        public async Task<(double At, string Line)> WaitForAsync(Func<string, bool> match, double seconds)
        {
            var deadline = _t.Now + seconds;
            while (true)
            {
                foreach (var l in _lines) if (match(l.Line)) return l;
                if (_t.Now > deadline)
                    throw new TimeoutException($"{_name}: line not seen; stdout: {string.Join(" | ", _lines.Select(l => l.Line))}; stderr: {string.Join(" | ", _stderr.Take(20))}");
                await Task.Delay(50);
            }
        }

        public async Task<bool> WaitForExitAsync(double seconds)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
            try { await _p.WaitForExitAsync(cts.Token); }
            catch (OperationCanceledException) { return false; }
            if (double.IsNaN(ExitedAt)) ExitedAt = _t.Now;
            _p.WaitForExit();   // drain stdout
            return true;
        }

        public void LogEvents(double since)
        {
            foreach (var (at, line) in _lines.Where(l => !l.Line.StartsWith("shutdown-timeout") && !l.Line.StartsWith("librdkafka")))
                _t.Log($"{_name}: t{(at - since):+0.0;-0.0} s {line}");
            if (!double.IsNaN(ExitedAt)) _t.Log($"{_name}: t{(ExitedAt - since):+0.0;-0.0} s (test) process exited, code {_p.ExitCode}");
            _t.Log($"{_name}: a line was read at most {MaxReadDelay:F1} s after it was written");
        }

        public void Dispose()
        {
            if (!_p.HasExited) _p.Kill();
            _p.Dispose();
        }
    }
}

static class Diag
{
    public static readonly ConcurrentQueue<string> Lines = new();
    static int _started; static readonly long T0 = Stopwatch.GetTimestamp();
    static double Now => Stopwatch.GetElapsedTime(T0).TotalSeconds;
    public static T Time<T>(string what, Func<T> f) { using var _ = Scope(what); return f(); }
    public static IDisposable Scope(string what) => new S(what, Now, SynchronizationContext.Current?.GetType().Name ?? (Thread.CurrentThread.IsThreadPoolThread ? "pool" : "thread"));
    sealed class S(string what, double at, string ctx) : IDisposable { public void Dispose() { if (Now - at > 0.15) Lines.Enqueue($"{at:F1} {what} blocked {Now - at:F2} s on {ctx}"); } }
    public static void Start()
    {
        if (Interlocked.Exchange(ref _started, 1) == 1) return;
        new Thread(() =>
        {
            while (true)
            {
                var a = Now; long ran = 0; ThreadPool.UnsafeQueueUserWorkItem(_ => Interlocked.Exchange(ref ran, Stopwatch.GetTimestamp()), null);
                Thread.Sleep(100); var slept = Now - a;
                while (Interlocked.Read(ref ran) == 0) Thread.Sleep(5);
                var wait = Stopwatch.GetElapsedTime(T0, Interlocked.Read(ref ran)).TotalSeconds - a;
                if (wait > 0.15 || slept > 0.2) Lines.Enqueue($"{a:F1} pool item waited {wait:F2} s (own thread slept {slept:F2} for 0.10); threads {ThreadPool.ThreadCount} pending {ThreadPool.PendingWorkItemCount}");
            }
        }) { IsBackground = true }.Start();
    }
}
