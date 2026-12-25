using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;

namespace KafkaStaticPartitions.Tests;

/// <summary>One group member with its own poll loop. It records its assignments, the partitions it read from, and the
/// lines of the librdkafka debug log that show which member the broker named as group leader.</summary>
public sealed class Member
{
    readonly IConsumer<Null, string> _consumer;
    readonly CancellationTokenSource _stop = new();
    readonly Task _loop;
    readonly object _gate = new();
    readonly HashSet<int> _assignment = [];
    readonly Stopwatch _clock;
    readonly Action<string> _log;
    volatile string _lastJoin = "";

    public string Name { get; }
    public ConcurrentDictionary<int, int> Read { get; } = new();
    public List<int> Assignment { get { lock (_gate) return [.. _assignment.Order()]; } }

    /// <summary>The last JoinGroup response this member got named itself as the leader.</summary>
    public bool IsLeader => _lastJoin.Contains("(me)");

    public Member(string name, string bootstrap, string topic, string group, string? groupInstanceId,
        PartitionAssignmentStrategy? assignor, Stopwatch clock, Action<string> log)
    {
        Name = name;
        _clock = clock;
        _log = log;
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = group,
            ClientId = name,
            GroupInstanceId = groupInstanceId,          // null = dynamic member, a value = static member
            PartitionAssignmentStrategy = assignor,     // null = the default (range, roundrobin)
            AutoOffsetReset = AutoOffsetReset.Earliest,
            Debug = "cgrp,metadata",                    // session timeout, metadata refresh and assignor keep their defaults
        };
        _consumer = new ConsumerBuilder<Null, string>(config)
            .SetPartitionsAssignedHandler((_, ps) => Record("assigned", ps.Select(p => p.Partition.Value), add: true))
            .SetPartitionsRevokedHandler((_, ps) => Record("revoked", ps.Select(p => p.Partition.Value), add: false))
            .SetErrorHandler((_, e) => Write($"error {e.Code}: {e.Reason}"))
            .SetLogHandler((_, m) => OnClientLog(m.Message))
            .Build();
        _consumer.Subscribe(topic);
        _loop = Task.Factory.StartNew(Poll, TaskCreationOptions.LongRunning);
    }

    void Write(string line) => _log($"{_clock.Elapsed.TotalSeconds,7:F1} s  {Name}: {line}");

    void OnClientLog(string message)
    {
        if (message.Contains("JoinGroup response: GenerationId"))
            _lastJoin = message;
        else if (!message.Contains("rejoining group") && !message.Contains("partition count") && !message.Contains("elected leader"))
            return;
        Write("client log: " + message[(message.IndexOf("]: ", StringComparison.Ordinal) is var i and >= 0 ? i + 3 : 0)..]);
    }

    void Record(string kind, IEnumerable<int> partitions, bool add)
    {
        var list = partitions.Order().ToList();
        lock (_gate)
            foreach (var p in list)
                if (add) _assignment.Add(p); else _assignment.Remove(p);
        Write($"{kind} [{string.Join(",", list)}]");
    }

    void Poll()
    {
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                if (_consumer.Consume(TimeSpan.FromMilliseconds(100)) is { Message: not null } result)
                    Read.AddOrUpdate(result.Partition.Value, 1, (_, n) => n + 1);
            }
            catch (KafkaException e)
            {
                Write($"exception {e.Error.Code}: {e.Error.Reason}");
                Thread.Sleep(100);
            }
        }
    }

    /// <summary>A normal shutdown. Close sends LeaveGroup for a dynamic member, not for a static one.</summary>
    public void Stop()
    {
        _stop.Cancel();
        _loop.Wait();
        _consumer.Close();
        _consumer.Dispose();
    }
}
