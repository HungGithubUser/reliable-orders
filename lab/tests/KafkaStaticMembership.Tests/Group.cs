using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace KafkaStaticMembership.Tests;

/// <summary>How a member goes away. Close leaves the group (a dynamic member sends LeaveGroup); DisposeOnly skips
/// Close, so the broker is told nothing, like a process that was killed.</summary>
public enum StopKind { Close, DisposeOnly }

public sealed record RebalanceEvent(string Kind, List<int> Partitions, TimeSpan At)
{
    public override string ToString() => $"{Kind} [{string.Join(",", Partitions)}]";
}

/// <summary>What the rest of the group saw while one member was stopped and started again.</summary>
public sealed record RestartResult(int Member, int OthersRevokedEvents, int OthersPartitionsRevoked, int OthersAssignedEvents,
    double RestartedPartitionsGapMs, double OtherPartitionsGapMs, TimeSpan From, TimeSpan To)
{
    public override string ToString() =>
        $"member {Member}: others saw {OthersRevokedEvents} revoked events ({OthersPartitionsRevoked} partitions), {OthersAssignedEvents} assigned events; " +
        $"longest gap on the restarted member's partitions {RestartedPartitionsGapMs:F0} ms, on the other partitions {OtherPartitionsGapMs:F0} ms";
}

/// <summary>One group member with its own poll loop, recording what its rebalance handlers are given.</summary>
public sealed class Member
{
    readonly IConsumer<Null, string> _consumer;
    readonly CancellationTokenSource _stop = new();
    readonly Task _loop;
    readonly object _gate = new();
    readonly List<RebalanceEvent> _events = [];
    readonly HashSet<int> _assignment = [];
    readonly Stopwatch _clock;
    readonly ConcurrentQueue<(int Partition, TimeSpan At)> _consumed;

    public ConcurrentQueue<string> Errors { get; } = new();
    public List<RebalanceEvent> Events { get { lock (_gate) return [.. _events]; } }
    public List<int> Assignment { get { lock (_gate) return [.. _assignment.Order()]; } }

    public Member(string bootstrap, string topic, string group, string? groupInstanceId, int? sessionTimeoutMs, int? heartbeatIntervalMs,
        Stopwatch clock, ConcurrentQueue<(int Partition, TimeSpan At)> consumed)
    {
        _clock = clock;
        _consumed = consumed;
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = group,
            GroupInstanceId = groupInstanceId,          // null = dynamic member, a value = static member
            AutoOffsetReset = AutoOffsetReset.Latest,
        };
        if (sessionTimeoutMs is { } ms)
            config.SessionTimeoutMs = ms;               // otherwise the librdkafka default
        if (heartbeatIntervalMs is { } heartbeat)
            config.HeartbeatIntervalMs = heartbeat;
        _consumer = new ConsumerBuilder<Null, string>(config)
            .SetPartitionsAssignedHandler((_, partitions) => Record("assigned", partitions, add: true))
            .SetPartitionsRevokedHandler((_, partitions) => Record("revoked", partitions.Select(p => p.TopicPartition).ToList(), add: false))
            .SetErrorHandler((_, e) => AddError($"{(e.IsFatal ? "FATAL " : "")}{e.Code}: {e.Reason}"))
            .Build();
        _consumer.Subscribe(topic);
        _loop = Task.Factory.StartNew(Poll, TaskCreationOptions.LongRunning);
    }

    void Record(string kind, List<TopicPartition> partitions, bool add)
    {
        lock (_gate)
        {
            _events.Add(new RebalanceEvent(kind, partitions.Select(p => p.Partition.Value).Order().ToList(), _clock.Elapsed));
            foreach (var p in partitions)
                if (add) _assignment.Add(p.Partition.Value); else _assignment.Remove(p.Partition.Value);
        }
    }

    void AddError(string error)
    {
        if (Errors.Count < 20)
            Errors.Enqueue(error);
    }

    void Poll()
    {
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                if (_consumer.Consume(TimeSpan.FromMilliseconds(100)) is { Message: not null } result)
                    _consumed.Enqueue((result.Partition.Value, _clock.Elapsed));
            }
            catch (KafkaException e)
            {
                AddError($"{(e.Error.IsFatal ? "FATAL " : "")}{e.Error.Code}: {e.Error.Reason}");
                Thread.Sleep(100);
            }
        }
    }

    public void Stop(StopKind kind)
    {
        _stop.Cancel();
        _loop.Wait();
        if (kind == StopKind.Close)
            _consumer.Close();
        _consumer.Dispose();
    }
}

/// <summary>A topic, a producer that writes to every partition all the time, and a consumer group on it.</summary>
public sealed class Group : IAsyncDisposable
{
    readonly string _bootstrap;
    readonly string _topic = $"orders-{Guid.NewGuid():N}";
    readonly string _group = $"g-{Guid.NewGuid():N}";
    readonly bool _staticMembership;
    readonly int? _sessionTimeoutMs;
    readonly int? _heartbeatIntervalMs;
    readonly int _partitions;
    readonly CancellationTokenSource _stopProducing = new();
    Task _producing = Task.CompletedTask;

    static readonly Stopwatch SharedClock = Stopwatch.StartNew();   // one clock, so that two groups can be compared
    public Stopwatch Clock => SharedClock;
    public ConcurrentQueue<(int Partition, TimeSpan At)> Consumed { get; } = new();
    public Member?[] Members { get; }
    IEnumerable<Member> Live => Members.OfType<Member>();

    Group(string bootstrap, int members, int partitions, bool staticMembership, int? sessionTimeoutMs, int? heartbeatIntervalMs)
    {
        _bootstrap = bootstrap;
        _partitions = partitions;
        _staticMembership = staticMembership;
        _sessionTimeoutMs = sessionTimeoutMs;
        _heartbeatIntervalMs = heartbeatIntervalMs;
        Members = new Member?[members];
    }

    public static async Task<Group> StartAsync(string bootstrap, bool staticMembership, int? sessionTimeoutMs, int? heartbeatIntervalMs = null, int members = 3, int partitions = 6)
    {
        var group = new Group(bootstrap, members, partitions, staticMembership, sessionTimeoutMs, heartbeatIntervalMs);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build())
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    await admin.CreateTopicsAsync([new TopicSpecification { Name = group._topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
                    break;
                }
                catch (CreateTopicsException e) when (e.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists)) { break; }
                catch (KafkaException) when (attempt < 3) { }   // a busy broker can time the request out
            }
        group._producing = Task.Run(group.ProduceAsync);
        for (var i = 0; i < members; i++)
            group.Members[i] = group.NewMember(i);
        await group.WaitForBalancedAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));   // let consumption settle before anything is measured
        return group;
    }

    /// <summary>A static member gets the same group.instance.id every time it starts, like a pod with a stable name.</summary>
    public Member NewMember(int index, string? instanceId = null) =>
        new(_bootstrap, _topic, _group, _staticMembership ? instanceId ?? $"orders-consumer-{index}" : null, _sessionTimeoutMs, _heartbeatIntervalMs, Clock, Consumed);

    async Task ProduceAsync()
    {
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = _bootstrap, LingerMs = 0 }).Build();
        for (var i = 0; !_stopProducing.IsCancellationRequested; i++)
        {
            producer.Produce(new TopicPartition(_topic, i % _partitions), new Message<Null, string> { Value = "x" });
            await Task.Delay(1);
        }
        producer.Flush(TimeSpan.FromSeconds(5));
    }

    /// <summary>Every partition is owned by a live member and the live members own the same number each.</summary>
    public async Task WaitForBalancedAsync(int timeoutSeconds = 90)
    {
        var deadline = DateTime.UtcNow.AddSeconds(timeoutSeconds);
        while (true)
        {
            var live = Live.Select(m => m.Assignment).ToList();
            if (live.Sum(a => a.Count) == _partitions && live.All(a => a.Count == _partitions / live.Count))
                return;
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException("group did not balance: " + string.Join(" / ", Live.Select(m => $"[{string.Join(",", m.Assignment)}] {string.Join(" | ", m.Errors)}")));
            await Task.Delay(50);
        }
    }

    /// <summary>The longest time between two consumed messages (by any member) on one of the partitions, inside the
    /// window. The window's edges count, so a partition nobody reads at all gives the whole window.</summary>
    public double LongestGapMs(IEnumerable<int> partitions, TimeSpan from, TimeSpan to)
    {
        var all = Consumed.ToArray();
        var longest = 0.0;
        foreach (var p in partitions)
        {
            var times = all.Where(c => c.Partition == p && c.At <= to).Select(c => c.At).Order().ToList();
            var before = times.Where(t => t < from).DefaultIfEmpty(from).Last();
            var points = new[] { before }.Concat(times.Where(t => t >= from)).Append(to).ToList();
            longest = Math.Max(longest, points.Zip(points.Skip(1), (x, y) => (y - x).TotalMilliseconds).Max());
        }
        return longest;
    }

    /// <summary>Stops one member, waits, starts it again and reports what the other members saw meanwhile.</summary>
    public async Task<RestartResult> RestartAsync(int index, StopKind stop, TimeSpan downtime, TimeSpan waitFirst = default)
    {
        await Task.Delay(waitFirst);
        var victim = Members[index]!;
        var owned = victim.Assignment;
        var others = Live.Where(m => m != victim).ToList();
        var seen = others.Select(m => m.Events.Count).ToList();
        var from = Clock.Elapsed;

        victim.Stop(stop);
        Members[index] = null;
        await Task.Delay(downtime);
        Members[index] = NewMember(index);
        await WaitForBalancedAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));   // a late rebalance would still be counted
        var to = Clock.Elapsed;

        var events = others.SelectMany((m, i) => m.Events.Skip(seen[i])).ToList();
        var revoked = events.Where(e => e.Kind == "revoked").ToList();
        return new RestartResult(index, revoked.Count, revoked.Sum(e => e.Partitions.Count), events.Count(e => e.Kind == "assigned"),
            LongestGapMs(owned, from, to), LongestGapMs(Enumerable.Range(0, _partitions).Except(owned), from, to), from, to);
    }

    /// <summary>Stops one member for good and reports how long its partitions went unread before the others had them.</summary>
    public async Task<double> StopForGoodAsync(int index, StopKind stop, TimeSpan waitFirst = default)
    {
        await Task.Delay(waitFirst);
        var victim = Members[index]!;
        var owned = victim.Assignment;
        var from = Clock.Elapsed;
        victim.Stop(stop);
        Members[index] = null;
        await WaitForBalancedAsync();                // the survivors own every partition
        await Task.Delay(TimeSpan.FromSeconds(2));
        return LongestGapMs(owned, from, Clock.Elapsed);
    }

    public async ValueTask DisposeAsync()
    {
        _stopProducing.Cancel();
        await _producing;
        foreach (var m in Live)
            m.Stop(StopKind.DisposeOnly);
    }
}
