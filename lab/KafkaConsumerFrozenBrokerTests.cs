using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// A Confluent.Kafka consumer (manual commit, EnableAutoCommit=false, default session.timeout.ms) when its only broker
/// freezes (docker pause) right before it commits a message: the TCP connections stay open and nothing answers, as in a
/// hung VM or a network partition. Does Commit throw, block, or succeed later? After the unpause, is the member removed
/// from the group, is a message processed twice, and does the consumer carry on by itself? With one broker the group
/// coordinator is frozen too, so a second member of the group cannot take over during the freeze.
/// Each test gets its own broker, so freezing it cannot disturb other tests.
/// The three scenarios are nested classes so xunit runs them in parallel (each class is its own test collection).
/// </summary>
public abstract class KafkaConsumerFrozenBrokerTests(ITestOutputHelper output) : IAsyncLifetime
{
    /// <summary>A freeze shorter than session.timeout.ms (librdkafka default 45000).</summary>
    public sealed class Freeze20s(ITestOutputHelper output) : KafkaConsumerFrozenBrokerTests(output)
    {
        [Fact]
        public Task Commit_blocks_for_the_freeze_then_succeeds() => RunAsync(20, secondConsumer: false);
    }

    /// <summary>A freeze longer than session.timeout.ms.</summary>
    public sealed class Freeze60s(ITestOutputHelper output) : KafkaConsumerFrozenBrokerTests(output)
    {
        [Fact]
        public Task Commit_blocks_for_the_freeze_and_the_member_is_removed() => RunAsync(60, secondConsumer: false);
    }

    /// <summary>A freeze longer than session.timeout.ms, with a second, idle member (one partition, so it owns nothing).</summary>
    public sealed class Freeze60sTwoConsumers(ITestOutputHelper output) : KafkaConsumerFrozenBrokerTests(output)
    {
        [Fact]
        public Task The_second_member_cannot_take_over_until_the_broker_is_back() => RunAsync(60, secondConsumer: true);
    }

    /// <summary>A freeze longer than both session.timeout.ms and socket.timeout.ms (librdkafka default 60000).</summary>
    public sealed class Freeze90s(ITestOutputHelper output) : KafkaConsumerFrozenBrokerTests(output)
    {
        [Fact]
        public Task Commit_blocks_past_the_request_timeout() => RunAsync(90, secondConsumer: false);
    }

    const int MessageCount = 10;
    const int FreezeAtOffset = 3;          // the broker is paused after this message is processed, right before its Commit

    private KafkaContainer _kafka = null!;
    private string _topic = null!;
    private readonly string _group = $"g-{Guid.NewGuid():N}";
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly ConcurrentQueue<(double At, string Text)> _events = new();
    private readonly ConcurrentQueue<(double At, string Text)> _logs = new();
    private readonly ConcurrentQueue<(double At, string Member, long Offset)> _processing = new();
    private readonly ConcurrentQueue<(string Member, double Took, Error? Error)> _freezeCommits = new();
    private readonly ConcurrentDictionary<string, int> _assignedCalls = new();
    private readonly TaskCompletionSource _allProduced = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private double _freezeStart = double.NaN, _freezeEnd = double.NaN;
    private int _frozen, _errorEvents;
    private Task _unpause = Task.CompletedTask;

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();
        _topic = $"frozen-consumer-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = _topic, NumPartitions = 1, ReplicationFactor = 1 }]);
                return;
            }
            catch (KafkaException) when (attempt < 5)
            {
                // A freshly started broker can answer "Failed while waiting for controller" for a few seconds.
                await Task.Delay(TimeSpan.FromSeconds(3));
            }
        }
    }

    public Task DisposeAsync() => _kafka.DisposeAsync().AsTask();

    protected async Task RunAsync(int freezeSeconds, bool secondConsumer)
    {
        var label = $"Freeze {freezeSeconds}s{(secondConsumer ? " two consumers" : "")}";
        using var stop = new CancellationTokenSource();
        var freeze = TimeSpan.FromSeconds(freezeSeconds);
        var members = new List<Task> { Task.Run(() => ConsumeLoop("A", freeze, stop.Token)) };
        await WaitUntilAsync(() => _assignedCalls.ContainsKey("A"), "A assigned");
        if (secondConsumer)
        {
            members.Add(Task.Run(() => ConsumeLoop("B", freeze, stop.Token)));
            await WaitUntilAsync(() => _assignedCalls.ContainsKey("B"), "B assigned");   // the group is stable: A owns partition 0
        }
        await Task.Delay(1000);
        await ProduceAsync();

        // Run until every message is processed and nothing has happened for 5 s after the unpause (at most 75 s after it).
        await WaitUntilAsync(() => !double.IsNaN(_freezeEnd), "unpause", freeze + TimeSpan.FromSeconds(30));
        var hardStop = _freezeEnd + 75;
        while (Now < hardStop)
        {
            var quiet = Now - Math.Max(_events.Max(e => e.At), _freezeEnd);
            if (_processing.Select(p => p.Offset).Distinct().Count() == MessageCount && quiet > 5) break;
            await Task.Delay(250);
        }
        stop.Cancel();
        await Task.WhenAll(members);
        await _unpause;

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        var committed = (await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(_group, [new TopicPartition(_topic, 0)])]))[0].Partitions[0].Offset.Value;
        var counts = Enumerable.Range(0, MessageCount).Select(o => _processing.Count(p => p.Offset == o)).ToArray();
        var afterUnpause = _processing.Where(p => p.At >= _freezeStart + 1).OrderBy(p => p.At).ToList();

        output.WriteLine($"{label}: librdkafka {Library.VersionString}; SessionTimeoutMs, HeartbeatIntervalMs, SocketTimeoutMs, MaxPollIntervalMs not set (librdkafka defaults); broker paused after offset {FreezeAtOffset} was processed, before its Commit");
        foreach (var (at, text) in _events.OrderBy(e => e.At)) output.WriteLine($"{label}: t{Rel(at)} s {text}");
        output.WriteLine($"{label}: processed count per offset: {string.Join(", ", counts.Select((c, o) => $"{o}:{c}"))}");
        output.WriteLine($"{label}: first offset processed after the unpause: {(afterUnpause.Count > 0 ? $"{afterUnpause[0].Offset} by {afterUnpause[0].Member}, {(afterUnpause[0].At < _freezeEnd ? "before UnpauseAsync returned" : $"{afterUnpause[0].At - _freezeEnd:F1} s after the unpause")}" : "none")}");
        output.WriteLine($"{label}: committed offset of the group at the end: {committed}; error handler events: {_errorEvents}");
        foreach (var (at, text) in _logs.OrderBy(l => l.At).Where(l => l.At >= _freezeStart && Interesting(l.Text)).Take(30))
            output.WriteLine($"{label}: log t{Rel(at)} s {text}");
        foreach (var line in await BrokerGroupLogAsync()) output.WriteLine($"{label}: broker {line}");

        // Commit of the message processed just before the freeze: blocked for the whole freeze, on A's consumer thread.
        var commit = Assert.Single(_freezeCommits);
        Assert.Equal("A", commit.Member);
        Assert.InRange(commit.Took, freezeSeconds - 1, freezeSeconds + 5);
        Assert.Equal(MessageCount, committed);                         // everything committed in the end
        Assert.All(counts, c => Assert.InRange(c, 1, 2));             // nothing lost
        Assert.All(counts.Where((_, o) => o != FreezeAtOffset), c => Assert.Equal(1, c));
        Assert.Empty(_processing.Where(p => p.At > _freezeStart + 0.5 && p.At < _freezeStart + freezeSeconds - 0.5)); // nobody processed anything during the freeze
        var sessionTimedOut = _logs.Any(l => l.Text.Contains("Consumer group session timed out"));
        if (freezeSeconds < 45)
        {
            Assert.Null(commit.Error);                                 // the Commit succeeded when the broker came back
            Assert.False(sessionTimedOut);
            Assert.DoesNotContain(_events, e => e.Text.Contains(" lost "));
            Assert.Equal(1, counts[FreezeAtOffset]);
        }
        else
        {
            // The Commit returned or threw UnknownMemberId (both seen at 60 s and at 90 s), and
            // either way the next owner started at offset 3 (commit not stored, offset 3 processed again) or 4 (stored).
            Assert.True(commit.Error is null || commit.Error.Code == ErrorCode.UnknownMemberId, $"Commit error {commit.Error?.Code}");
            Assert.True(sessionTimedOut);                              // librdkafka gave up on the session during the freeze
            Assert.Contains(_events, e => e.Text.StartsWith("A lost [0]"));
            if (!secondConsumer) Assert.Equal("A", afterUnpause[0].Member);
            Assert.InRange(afterUnpause[0].Offset, FreezeAtOffset, FreezeAtOffset + 1);
            Assert.Equal(afterUnpause[0].Offset == FreezeAtOffset ? 2 : 1, counts[FreezeAtOffset]);
        }
    }

    void ConsumeLoop(string name, TimeSpan freeze, CancellationToken stop)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
            {
                BootstrapServers = _kafka.GetBootstrapAddress(),
                GroupId = _group,
                ClientId = $"consumer-{name.ToLowerInvariant()}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                Debug = "cgrp",                                        // to see session timeouts and commit retries
            })
            .SetLogHandler((_, m) => _logs.Enqueue((Now, $"{name} {m.Facility}: {m.Message}")))
            .SetErrorHandler((_, e) => { Interlocked.Increment(ref _errorEvents); Event($"{name} error handler: {e.Code} fatal={e.IsFatal} \"{e.Reason}\""); })
            .SetPartitionsAssignedHandler((_, ps) => { _assignedCalls.AddOrUpdate(name, 1, (_, n) => n + 1); Event($"{name} assigned [{string.Join(",", ps.Select(p => p.Partition.Value))}]"); })
            .SetPartitionsRevokedHandler((_, ps) => Event($"{name} revoked [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
            .SetPartitionsLostHandler((_, ps) => Event($"{name} lost [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
            .Build();
        consumer.Subscribe(_topic);
        var consumeCallsInFreeze = 0;
        var longestConsumeInFreeze = 0.0;
        while (!stop.IsCancellationRequested)
        {
            ConsumeResult<string, string>? r;
            var started = Now;
            try { r = consumer.Consume(TimeSpan.FromMilliseconds(250)); }
            catch (ConsumeException e) { Event($"{name} Consume threw ConsumeException {e.Error.Code} \"{e.Error.Reason}\""); continue; }
            var took = Now - started;
            if (InFreeze(started)) { consumeCallsInFreeze++; longestConsumeInFreeze = Math.Max(longestConsumeInFreeze, took); }
            if (took > 1) Event($"{name} Consume(250 ms) took {took:F1} s, returned {(r is null ? "null" : $"offset {r.Offset.Value}")}");
            if (r is null) continue;

            _processing.Enqueue((Now, name, r.Offset.Value));
            Event($"{name} processed offset {r.Offset.Value} (time #{_processing.Count(p => p.Offset == r.Offset.Value)})");
            var freezing = r.Offset.Value == FreezeAtOffset && Interlocked.Exchange(ref _frozen, 1) == 0;
            if (freezing)
            {
                _allProduced.Task.Wait();                              // the producer is done, so no produce request is caught in the freeze
                _kafka.PauseAsync().GetAwaiter().GetResult();
                _freezeStart = Now;
                Event($"broker paused (docker pause); {name} calls Commit for offset {r.Offset.Value}");
                _unpause = Task.Run(async () =>
                {
                    await Task.Delay(freeze);
                    await _kafka.UnpauseAsync();
                    _freezeEnd = Now;
                    Event("broker unpaused (docker unpause)");
                });
            }

            var commitStart = Now;
            try
            {
                consumer.Commit(r);
                if (freezing) _freezeCommits.Enqueue((name, Now - commitStart, null));
                if (freezing || Now - commitStart > 1 || !double.IsNaN(_freezeStart))
                    Event($"{name} Commit(offset {r.Offset.Value}) returned after {Now - commitStart:F1} s");
            }
            catch (KafkaException e)
            {
                if (freezing) _freezeCommits.Enqueue((name, Now - commitStart, e.Error));
                Event($"{name} Commit(offset {r.Offset.Value}) threw {e.GetType().Name} after {Now - commitStart:F1} s: Error.Code={e.Error.Code}, IsFatal={e.Error.IsFatal}, \"{e.Error.Reason}\"");
            }
        }
        if (consumeCallsInFreeze > 0 && name == "B")
            Event($"{name} while the broker was frozen: {consumeCallsInFreeze} Consume(250 ms) calls, all returned null, longest {longestConsumeInFreeze:F2} s");
        consumer.Close();
    }

    async Task ProduceAsync()
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        for (var i = 0; i < MessageCount; i++)
            await producer.ProduceAsync(_topic, new Message<string, string> { Key = $"order-{i}", Value = "v" });
        _allProduced.SetResult();
    }

    async Task<IEnumerable<string>> BrokerGroupLogAsync()
    {
        var (stdout, stderr) = await _kafka.GetLogsAsync(timestampsEnabled: false);
        return (stdout + "\n" + stderr).Split('\n')
            .Where(l => l.Contains(_group) && (l.Contains("has failed") || l.Contains("Pending member") || l.Contains("Stabilized")))
            .Select(l => l.Trim().Replace(_group, "g").Replace(" (kafka.coordinator.group.GroupCoordinator)", ""))
            .Take(15);
    }

    static bool Interesting(string m) =>
        m.Contains("SESSTMOUT") || m.Contains("REQTMOUT: [thrd:GroupCoordinator]: GroupCoordinator/1: Timed out HeartbeatRequest") ||
        m.Contains("marking the coordinator") || m.Contains("heartbeat error") ||
        (m.Contains("OffsetCommit for") && !m.Contains("returned: Success"));

    double Now => _clock.Elapsed.TotalSeconds;
    string Rel(double at) { var d = Math.Round(at - _freezeStart, 1); return (d < 0 ? "-" : "+") + Math.Abs(d).ToString("F1", CultureInfo.InvariantCulture); }
    bool InFreeze(double at) => !double.IsNaN(_freezeStart) && at >= _freezeStart && (double.IsNaN(_freezeEnd) || at < _freezeEnd);
    void Event(string text) => _events.Enqueue((Now, text));

    async Task WaitUntilAsync(Func<bool> condition, string what, TimeSpan? timeout = null)
    {
        var deadline = Now + (timeout ?? TimeSpan.FromSeconds(30)).TotalSeconds;
        while (!condition())
        {
            if (Now > deadline) throw new TimeoutException($"Timed out waiting for {what}");
            await Task.Delay(100);
        }
    }
}
