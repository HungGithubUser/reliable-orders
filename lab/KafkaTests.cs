using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
[assembly: CollectionBehavior(DisableTestParallelization = true)]
namespace Lab;

public abstract class KafkaBase : IAsyncLifetime
{
    readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
    protected string Servers = "";
    public async Task InitializeAsync() { await _kafka.StartAsync(); Servers = _kafka.GetBootstrapAddress(); }
    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    protected async Task<string> Topic(int messages, int partitions = 1)
    {
        var topic = "t-" + Guid.NewGuid().ToString("N");
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Servers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        using var p = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = Servers }).Build();
        for (var i = 0; i < messages; i++) await p.ProduceAsync(topic, new Message<Null, string> { Value = "m" + i });
        return topic;
    }
    // Reads the group's committed offset with a consumer that never joins the group.
    protected string Committed(string group, string topic, int partition = 0)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = Servers, GroupId = group, EnableAutoCommit = false }).Build();
        var o = c.Committed([new TopicPartition(topic, partition)], TimeSpan.FromSeconds(15)).Single().Offset;
        return o == Offset.Unset ? "none" : o.Value.ToString();
    }
    protected static string Err(Exception e) => e is KafkaException k ? $"{e.GetType().Name} {k.Error.Code}" : $"{e.GetType().Name} {e.Message}";
}

// Five messages; the handler of m2 throws and the consumer stops. Is m2 delivered again to the next consumer of the group?
public sealed class CommitWithoutArguments(ITestOutputHelper output) : KafkaBase
{
    [Fact]
    public async Task Failed_message()
    {
        foreach (var (name, autoCommit, autoStore, how, commitAtStop) in new (string, bool, bool, string, bool)[]
        {
            ("autoCommit=false autoStore=default Commit()+Close()", false, true, "none", true),
            ("autoCommit=default autoStore=default Commit()+Close()", true, true, "none", true),
            ("autoCommit=default autoStore=default Close() only", true, true, "none", false),
            ("autoCommit=default autoStore=false StoreOffset-after-success Commit()+Close()", true, false, "store", true),
            ("autoCommit=false autoStore=default Commit(result)-after-success Close() only", false, true, "commit", false),
            ("autoCommit=false autoStore=default no-commit Close() only", false, true, "none", false),
        })
        {
            var topic = await Topic(5); var group = "g-" + topic;
            var handled = new List<string>(); string? failed = null; var commit = "not called";
            var cfg = new ConsumerConfig { BootstrapServers = Servers, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest };
            if (!autoCommit) cfg.EnableAutoCommit = false;
            if (!autoStore) cfg.EnableAutoOffsetStore = false;
            using (var c = new ConsumerBuilder<Ignore, string>(cfg).Build())
            {
                c.Subscribe(topic);
                try
                {
                    while (true)
                    {
                        var r = c.Consume(TimeSpan.FromSeconds(30)) ?? throw new TimeoutException("no message");
                        try
                        {
                            if (r.Message.Value == "m2") throw new InvalidOperationException("handler failed");
                            handled.Add(r.Message.Value);
                        }
                        catch (InvalidOperationException) { failed = $"{r.Message.Value}@{r.Offset.Value}"; throw; }
                        if (how == "store") c.StoreOffset(r);
                        if (how == "commit") c.Commit(r);
                    }
                }
                catch (InvalidOperationException) { }
                finally
                {
                    if (commitAtStop)
                        try { commit = "returned " + string.Join(",", c.Commit().Select(o => o.Offset.Value)); }
                        catch (KafkaException e) { commit = Err(e); }
                    c.Close();
                }
            }
            Assert.Equal("m2@2", failed);
            var committed = Committed(group, topic);
            var next = new List<string>();
            using (var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = Servers, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false, EnablePartitionEof = true }).Build())
            {
                c.Subscribe(topic);
                while (true)
                {
                    var r = c.Consume(TimeSpan.FromSeconds(30)) ?? throw new TimeoutException("no EOF");
                    if (r.IsPartitionEOF) break;
                    next.Add(r.Message.Value);
                }
                c.Close();
            }
            output.WriteLine($"RESULT commit | {name} | handled {string.Join(",", handled)} failed {failed} | Commit() {commit} | committed {committed} | next consumer got {string.Join(",", next)} | m2 {(next.Contains("m2") ? "delivered again" : "LOST")}");
        }
    }
}

// A stops polling for longer than max.poll.interval.ms, B takes the partition, finishes it and commits 10. Then A polls again.
public sealed class LostPartitions(ITestOutputHelper output) : KafkaBase
{
    [Fact]
    public async Task After_max_poll()
    {
        foreach (var strategy in new[] { PartitionAssignmentStrategy.CooperativeSticky, PartitionAssignmentStrategy.Range })
            foreach (var withLost in new[] { true, false })
                foreach (var action in new[] { "commit", "store" })
                    await Case(strategy, withLost, action);
    }

    // As above, but B is a member with its own partition before A stops polling, so no rebalance is waiting for A.
    [Fact]
    public async Task After_max_poll_in_a_stable_group()
    {
        foreach (var strategy in new[] { PartitionAssignmentStrategy.CooperativeSticky, PartitionAssignmentStrategy.Range })
            foreach (var withLost in new[] { true, false })
                await Stable(strategy, withLost);
    }

    async Task Stable(PartitionAssignmentStrategy strategy, bool withLost)
    {
        var topic = await Topic(0, 2); var group = "g-" + topic;
        ConsumerConfig Cfg() => new()
        {
            BootstrapServers = Servers, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false,
            SessionTimeoutMs = 6000, HeartbeatIntervalMs = 1000, MaxPollIntervalMs = 6000, PartitionAssignmentStrategy = strategy
        };
        var log = new ConcurrentQueue<string>(); var clock = Stopwatch.StartNew(); void Note(string s) => log.Enqueue($"{clock.Elapsed.TotalSeconds:0.0}s {s}");
        var stalled = false; var kind = "none"; var acted = "-"; string? afterAction = null; TopicPartition? mine = null;
        void Handle(string which, IConsumer<Ignore, string> c, List<TopicPartitionOffset> parts)
        {
            Note($"A {which} handler [{string.Join(",", parts.Select(p => p.Partition.Value))}]");
            if (!stalled || kind != "none") return;
            kind = which;
            try { c.Commit([new TopicPartitionOffset(mine!, 4)]); acted = "succeeded"; } catch (Exception e) { acted = Err(e); }
            afterAction = Committed(group, topic, mine!.Partition);
        }
        var ab = new ConsumerBuilder<Ignore, string>(Cfg()).SetPartitionsAssignedHandler((_, p) => Note($"A assigned [{string.Join(",", p.Select(x => x.Partition.Value))}]")).SetPartitionsRevokedHandler((c, p) => Handle("revoked", c, p));
        if (withLost) ab.SetPartitionsLostHandler((c, p) => Handle("lost", c, p));
        using var a = ab.Build(); a.Subscribe(topic);
        var bGot = new ConcurrentQueue<string>(); using var stop = new CancellationTokenSource(); var bOwns = 0;
        var b = Task.Run(() =>
        {
            using var c = new ConsumerBuilder<Ignore, string>(Cfg()).Build(); c.Subscribe(topic);
            while (!stop.IsCancellationRequested)
                try { var r = c.Consume(200); Volatile.Write(ref bOwns, c.Assignment.Count); if (r is null) continue; bGot.Enqueue($"p{r.Partition.Value}:{r.Message.Value}"); c.Commit(r); }
                catch (KafkaException e) { Note("B " + Err(e)); }
            c.Close();
        });
        for (var sw = Stopwatch.StartNew(); a.Assignment.Count != 1 || Volatile.Read(ref bOwns) != 1;) { Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60)); Assert.Null(a.Consume(100)); }
        mine = a.Assignment.Single(); Note($"stable: A owns {mine.Partition.Value}");
        using (var p = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = Servers }).Build())
            for (var i = 0; i < 10; i++) await p.ProduceAsync(mine, new Message<Null, string> { Value = "m" + i });
        for (var i = 0; i < 3; i++) a.Commit(a.Consume(TimeSpan.FromSeconds(30))!);
        Note($"A handles {a.Consume(TimeSpan.FromSeconds(30))!.Message.Value}, committed {Committed(group, topic, mine.Partition)}");
        for (var sw = Stopwatch.StartNew(); Committed(group, topic, mine.Partition) != "10"; Thread.Sleep(200)) Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60), string.Join("; ", log));
        var bBefore = string.Join(",", bGot); stalled = true; Note("A polls again");
        var errors = new List<string>(); var aGot = new List<string>();
        for (var end = Stopwatch.StartNew(); end.Elapsed < TimeSpan.FromSeconds(12);)
            try { var r = a.Consume(200); if (r != null) aGot.Add(r.Message.Value); } catch (Exception e) { errors.Add(Err(e)); Note("A Consume: " + Err(e)); }
        var end12 = Committed(group, topic, mine.Partition); var owns = a.Assignment.Contains(mine); string late;
        try { a.Commit([new TopicPartitionOffset(mine, 4)]); late = "succeeded"; } catch (Exception e) { late = Err(e); }
        var afterLate = Committed(group, topic, mine.Partition);
        stop.Cancel(); await b; a.Close();
        output.WriteLine($"RESULT stable | {strategy} | lost handler {(withLost ? "set" : "not set")} | A errors {string.Join(",", errors)} | B took over and handled {bBefore} | handler called {kind} | commit(4) in it: {acted}, committed after it {afterAction}, 12s later {end12} | A got {string.Join(",", aGot)} | late commit(4), A is a member again and owns it: {owns}: {late}, committed {afterLate}");
        output.WriteLine("  timeline: " + string.Join("; ", log));
    }

    async Task Case(PartitionAssignmentStrategy strategy, bool withLost, string action)
    {
        var topic = await Topic(10); var group = "g-" + topic; var tp = new TopicPartition(topic, 0);
        ConsumerConfig Cfg() => new()
        {
            BootstrapServers = Servers, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = action == "store", EnableAutoOffsetStore = false,
            AutoCommitIntervalMs = 1000, SessionTimeoutMs = 6000, HeartbeatIntervalMs = 1000, MaxPollIntervalMs = 6000, PartitionAssignmentStrategy = strategy
        };
        var log = new ConcurrentQueue<string>(); var clock = Stopwatch.StartNew();
        void Note(string s) => log.Enqueue($"{clock.Elapsed.TotalSeconds:0.0}s {s}");
        var stalled = false; var acted = "handler not called"; var kind = "none"; string? afterAction = null;

        void Handle(string which, IConsumer<Ignore, string> c, List<TopicPartitionOffset> parts)
        {
            Note($"A {which} handler [{string.Join(",", parts.Select(p => p.Partition.Value + "@" + p.Offset))}]");
            if (!stalled || kind != "none") return;
            kind = which;
            // What a handler for an ordinary revoke does: save the offset of the last message that A finished (m3 -> 4).
            try
            {
                if (action == "commit") c.Commit([new TopicPartitionOffset(tp, 4)]); else c.StoreOffset(new TopicPartitionOffset(tp, 4));
                acted = "succeeded";
            }
            catch (Exception e) { acted = Err(e); }
            Note($"A {action}(4) in the {which} handler: {acted}");
            afterAction = Committed(group, topic);
        }

        var ab = new ConsumerBuilder<Ignore, string>(Cfg())
            .SetPartitionsAssignedHandler((_, p) => Note($"A assigned [{string.Join(",", p.Select(x => x.Partition.Value))}]"))
            .SetPartitionsRevokedHandler((c, p) => Handle("revoked", c, p));
        if (withLost) ab.SetPartitionsLostHandler((c, p) => Handle("lost", c, p));
        using var a = ab.Build();
        a.Subscribe(topic);
        for (var i = 0; i < 3; i++) { var r = a.Consume(TimeSpan.FromSeconds(30))!; a.Commit(r); }
        var m3 = a.Consume(TimeSpan.FromSeconds(30))!; Note($"A handles {m3.Message.Value}, committed {Committed(group, topic)}");

        var bGot = new ConcurrentQueue<string>(); using var stop = new CancellationTokenSource();
        var b = Task.Run(() =>
        {
            using var c = new ConsumerBuilder<Ignore, string>(Cfg())
                .SetPartitionsAssignedHandler((_, p) => Note($"B assigned [{string.Join(",", p.Select(x => x.Partition.Value))}]"))
                .SetPartitionsRevokedHandler((_, p) => Note($"B revoked [{string.Join(",", p.Select(x => x.Partition.Value))}]")).Build();
            c.Subscribe(topic);
            while (!stop.IsCancellationRequested)
                try { var r = c.Consume(200); if (r is null) continue; bGot.Enqueue(r.Message.Value); c.Commit(r); if (r.Offset == 9) Note("B committed 10"); }
                catch (KafkaException e) { Note("B " + Err(e)); }
            c.Close();
        });
        var sw = Stopwatch.StartNew();                         // A does not poll now
        while (Committed(group, topic) != "10") { Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60), string.Join("; ", log)); Thread.Sleep(200); }
        var before = Committed(group, topic); var bBefore = string.Join(",", bGot);
        stalled = true; Note("A polls again");
        var errors = new List<string>(); var aGot = new List<string>();
        for (var end = Stopwatch.StartNew(); end.Elapsed < TimeSpan.FromSeconds(12);)
            try { var r = a.Consume(200); if (r != null) aGot.Add(r.Message.Value); }
            catch (Exception e) { errors.Add(Err(e)); Note("A Consume: " + Err(e)); }
        var after = Committed(group, topic);
        stop.Cancel(); await b; a.Close();
        output.WriteLine($"RESULT lost | {strategy} | lost handler {(withLost ? "set" : "not set")} | A errors {string.Join(",", errors)} | B took over and handled {bBefore} | handler called {kind} | {action}(4) in it: {acted} | committed before {before}, right after {afterAction}, 12s later {after} | A got {string.Join(",", aGot)} | B total {string.Join(",", bGot)}");
        output.WriteLine("  timeline: " + string.Join("; ", log));
    }
}
