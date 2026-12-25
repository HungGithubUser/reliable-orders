using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace KafkaStaticPartitions.Tests;

/// <summary>
/// Two consumers in one group, a topic that goes from 3 to 6 partitions, and then one consumer is restarted. Measured:
/// how long until the group owns all 6 partitions. The tests assert that the case really happened (who was the leader,
/// how long the member was away); the time itself is a measurement and is printed.
/// </summary>
public class AddPartitionsRestartTests(ITestOutputHelper output) : IAsyncLifetime
{
    static readonly TimeSpan SessionTimeout = TimeSpan.FromSeconds(45);       // librdkafka default
    static readonly TimeSpan ShortDowntime = TimeSpan.FromSeconds(2);
    static readonly TimeSpan LongDowntime = TimeSpan.FromSeconds(60);
    static readonly TimeSpan Limit = TimeSpan.FromMinutes(7);                 // longer than the 5-minute metadata refresh

    readonly string _topic = $"orders-{Guid.NewGuid():N}";
    readonly string _group = $"g-{Guid.NewGuid():N}";
    readonly Stopwatch _clock = Stopwatch.StartNew();
    readonly ConcurrentQueue<string> _log = new();
    readonly List<Member> _live = [];
    KafkaContainer _kafka = null!;
    string _bootstrap = "";

    PartitionAssignmentStrategy? _assignor;

    public Task InitializeAsync() => Task.CompletedTask;

    async Task StartBrokerAsync(string image)
    {
        _kafka = new KafkaBuilder(image).Build();
        await _kafka.StartAsync();
        _bootstrap = _kafka.GetBootstrapAddress();
    }

    public async Task DisposeAsync()
    {
        foreach (var m in _live)
            m.Stop();
        if (_kafka is not null)
            await _kafka.DisposeAsync();
    }

    [Fact] public Task Dynamic_restart_leader() => RunAsync("dynamic, restart the leader", isStatic: false, leader: true, ShortDowntime);
    [Fact] public Task Dynamic_restart_other() => RunAsync("dynamic, restart the other member", isStatic: false, leader: false, ShortDowntime);
    [Fact] public Task Static_restart_leader() => RunAsync("static, restart the leader", isStatic: true, leader: true, ShortDowntime);
    [Fact] public Task Static_restart_other() => RunAsync("static, restart the other member", isStatic: true, leader: false, ShortDowntime);
    [Fact] public Task Static_long_stop_leader() => RunAsync("static, leader away for 60 s", isStatic: true, leader: true, LongDowntime);
    [Fact] public Task Static_long_stop_other() => RunAsync("static, other member away for 60 s", isStatic: true, leader: false, LongDowntime);
    [Fact] public Task Static_extra_member() => RunAsync("static, start a third member", isStatic: true, leader: null, TimeSpan.Zero);

    // Part 2. Every run gets a new broker, topic and group.
    const string Kafka4 = "apache/kafka:4.4.0";

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public Task Kafka4_restart_leader(int run) => RunAsync($"Kafka 4.4, static, restart the leader, run {run}", isStatic: true, leader: true, ShortDowntime, Kafka4);

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public Task Kafka4_third_member(int run) => RunAsync($"Kafka 4.4, static, start a third member, run {run}", isStatic: true, leader: null, TimeSpan.Zero, Kafka4);

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public Task Cooperative_restart_leader(int run) => RunAsync($"cooperative-sticky, static, restart the leader, run {run}", isStatic: true, leader: true, ShortDowntime, assignor: PartitionAssignmentStrategy.CooperativeSticky);

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public Task Cooperative_third_member(int run) => RunAsync($"cooperative-sticky, static, start a third member, run {run}", isStatic: true, leader: null, TimeSpan.Zero, assignor: PartitionAssignmentStrategy.CooperativeSticky);

    [Theory, InlineData(1), InlineData(2), InlineData(3)]
    public Task No_restart(int run) => RunAsync($"static, nothing restarted, run {run}", isStatic: true, leader: null, TimeSpan.Zero, third: false);

    /// <param name="leader">Restart the leader (true) or the other member (false); null restarts nobody.</param>
    /// <param name="third">If nobody is restarted: start a third member.</param>
    async Task RunAsync(string label, bool isStatic, bool? leader, TimeSpan downtime,
        string image = "confluentinc/cp-kafka:7.7.1", PartitionAssignmentStrategy? assignor = null, bool third = true)
    {
        _assignor = assignor;
        await StartBrokerAsync(image);
        try
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrap }).Build();
            await admin.CreateTopicsAsync([new TopicSpecification { Name = _topic, NumPartitions = 3, ReplicationFactor = 1 }]);

            // Start at different moments, as pods do, so that their metadata refreshes do not coincide.
            Start("member-0", isStatic);
            await Task.Delay(TimeSpan.FromSeconds(20));
            Start("member-1", isStatic);
            await WaitAsync(() => _live.All(m => m.Assignment.Count > 0) && Owned().Count == 3, TimeSpan.FromSeconds(90));
            await Task.Delay(TimeSpan.FromSeconds(15));

            Assert.Equal(3, Owned().Count);
            var first = Assert.Single(_live, m => m.IsLeader);              // exactly one member was named leader
            Note($"before: {Describe()}; leader {first.Name}");

            await admin.CreatePartitionsAsync([new PartitionsSpecification { Topic = _topic, IncreaseTo = 6 }]);
            Assert.True(await WaitAsync(() => admin.GetMetadata(_topic, TimeSpan.FromSeconds(10)).Topics[0].Partitions.Count == 6, TimeSpan.FromSeconds(30)));
            var added = _clock.Elapsed;
            Note("the broker reports 6 partitions");

            var away = TimeSpan.Zero;
            Task<(bool Ok, TimeSpan At)> owns;
            if (leader is { } restartLeader)
            {
                var victim = _live.Single(m => m.IsLeader == restartLeader);
                Note($"stopping {victim.Name}, leader: {victim.IsLeader}");
                var stopped = _clock.Elapsed;
                _live.Remove(victim);
                victim.Stop();
                owns = OwnsAllAsync();
                await Task.Delay(downtime);
                Start(victim.Name, isStatic);
                away = _clock.Elapsed - stopped;
                Note($"started {victim.Name} again after {away.TotalSeconds:F1} s");
                Assert.Equal(downtime > SessionTimeout, away > SessionTimeout);
            }
            else
            {
                if (third)
                    Start("member-2", isStatic);
                owns = OwnsAllAsync();
            }

            var (ok, at) = await owns;
            var seconds = (at - added).TotalSeconds;
            Note($"after: {Describe()}");

            if (leader is null && third && ok)
            {
                // Take the extra member away again: the two that stay must end up with all 6.
                var extra = _live.Single(m => m.Name == "member-2");
                var from = _clock.Elapsed;
                _live.Remove(extra);
                extra.Stop();
                var kept = await WaitAsync(() => Owned().Count == 6, TimeSpan.FromMinutes(2));
                Note($"third member stopped: the other two own 6 partitions: {kept}, after {(_clock.Elapsed - from).TotalSeconds:F1} s; {Describe()}");
            }

            // An independent check: one message to every partition, and which of them the group reads.
            await WaitAsync(() => _live.All(m => m.Assignment.Count > 0), TimeSpan.FromSeconds(60));
            await Task.Delay(TimeSpan.FromSeconds(5));
            using (var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = _bootstrap }).Build())
                for (var p = 0; p < 6; p++)
                    await producer.ProduceAsync(new TopicPartition(_topic, p), new Message<Null, string> { Value = "x" });
            await Task.Delay(TimeSpan.FromSeconds(10));
            var read = _live.SelectMany(m => m.Read.Keys).Distinct().Order().ToList();

            Note($"RESULT {label}: leader before {first.Name}; away {away.TotalSeconds:F1} s; " +
                 $"{(ok ? $"group owned 6 partitions {seconds:F1} s after the add" : $"group did NOT own 6 partitions within {seconds:F0} s, it owned {Owned().Count}")}; " +
                 $"messages read from partitions [{string.Join(",", read)}]; end: {Describe()}");
            Assert.Equal(Owned(), read);
            if (!isStatic)
                Assert.True(ok && seconds < 90);
        }
        finally
        {
            foreach (var line in _log)
                output.WriteLine(line);
            var (stdout, stderr) = await _kafka.GetLogsAsync();
            foreach (var line in (stdout + "\n" + stderr).Split('\n').Where(l => (l.Contains(_group) && l.Contains("GroupCoordinator")) || l.Contains("Kafka version")))
                output.WriteLine("broker: " + line.Trim());
        }
    }

    void Start(string name, bool isStatic) =>
        _live.Add(new Member(name, _bootstrap, _topic, _group, isStatic ? name : null, _assignor, _clock, _log.Enqueue));

    async Task<(bool Ok, TimeSpan At)> OwnsAllAsync() => (await WaitAsync(() => Owned().Count == 6, Limit), _clock.Elapsed);

    List<int> Owned() => _live.SelectMany(m => m.Assignment).Distinct().Order().ToList();

    string Describe() => string.Join(", ", _live.Select(m => $"{m.Name} [{string.Join(",", m.Assignment)}]"));

    void Note(string line) => _log.Enqueue($"{_clock.Elapsed.TotalSeconds,7:F1} s  TEST: {line}");

    static async Task<bool> WaitAsync(Func<bool> condition, TimeSpan limit)
    {
        var watch = Stopwatch.StartNew();
        while (!condition())
        {
            if (watch.Elapsed > limit) return false;
            await Task.Delay(50);
        }
        return true;
    }
}
