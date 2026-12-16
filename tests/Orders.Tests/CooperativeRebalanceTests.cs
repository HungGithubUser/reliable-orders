using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// What a consumer's partitions-assigned and partitions-revoked handlers see when a second consumer joins the group,
/// with the default eager assignor and with CooperativeSticky, on a real broker. Eager takes every partition away from
/// every member on each rebalance; cooperative only moves the partitions that change owner.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class CooperativeRebalanceTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task With_the_eager_assignor_a_joining_consumer_takes_every_partition_away_first()
    {
        var topic = await CreateTopicAsync(4);
        var group = $"g-{Guid.NewGuid():N}";
        using var a = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.Range);
        await a.WaitForAssignmentAsync(4);

        using var b = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.Range);
        await a.WaitForAssignmentAsync(2);
        await b.WaitForAssignmentAsync(2);

        output.WriteLine("eager A: " + string.Join(" | ", a.Events));
        Assert.Equal(["assigned 4", "revoked 4", "assigned 2"], a.Events.Select(e => e.Summary));
    }

    [Fact]
    public async Task With_cooperative_sticky_a_joining_consumer_only_takes_the_partitions_that_move()
    {
        var topic = await CreateTopicAsync(4);
        var group = $"g-{Guid.NewGuid():N}";
        using var a = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.CooperativeSticky);
        await a.WaitForAssignmentAsync(4);

        using var b = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.CooperativeSticky);
        await a.WaitForAssignmentAsync(2);
        await b.WaitForAssignmentAsync(2);

        output.WriteLine("cooperative A: " + string.Join(" | ", a.Events));
        output.WriteLine("cooperative B: " + string.Join(" | ", b.Events));
        Assert.Equal("assigned 4", a.Events[0].Summary);
        var revoked = Assert.Single(a.Events, e => e.Kind == "revoked");
        Assert.Equal(2, revoked.Partitions.Count);                                          // only the two that move
        Assert.Equal(revoked.Partitions.Order(), b.Events.Where(e => e.Kind == "assigned").SelectMany(e => e.Partitions).Order());
        Assert.DoesNotContain(a.Events, e => e.Kind == "revoked" && e.Partitions.Count == 4); // never stopped everything
    }

    [Fact]
    public async Task Eager_and_cooperative_members_cannot_share_a_group()
    {
        var topic = await CreateTopicAsync(4);
        var group = $"g-{Guid.NewGuid():N}";
        using var a = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.Range);
        await a.WaitForAssignmentAsync(4);

        using var b = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.CooperativeSticky);
        await Task.Delay(TimeSpan.FromSeconds(10));

        output.WriteLine("mixed A: " + string.Join(" | ", a.Events) + " errors: " + string.Join(" | ", a.Errors));
        output.WriteLine("mixed B: " + string.Join(" | ", b.Events) + " errors: " + string.Join(" | ", b.Errors));
        Assert.Equal(4, a.Assignment.Count);   // the first member keeps everything
        Assert.Empty(b.Assignment);            // the newcomer never gets a partition
        Assert.NotEmpty(b.Errors);
    }

    [Fact]
    public async Task Switching_to_cooperative_works_once_every_eager_member_has_left()
    {
        var topic = await CreateTopicAsync(4);
        var group = $"g-{Guid.NewGuid():N}";
        using (var old = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.Range))
            await old.WaitForAssignmentAsync(4);   // Dispose closes the consumer: it leaves the group

        using var upgraded = new Member(infra.KafkaBootstrapServers, topic, group, PartitionAssignmentStrategy.CooperativeSticky);
        await upgraded.WaitForAssignmentAsync(4);
        Assert.Empty(upgraded.Errors);
    }

    [Fact]
    public async Task Benchmark_longest_pause_of_the_first_consumer_while_a_second_joins()
    {
        if (Environment.GetEnvironmentVariable("ORDERS_BENCH") != "1")
            return; // timing only; run with ORDERS_BENCH=1

        for (var run = 1; run <= 2; run++)
            foreach (var strategy in new[] { PartitionAssignmentStrategy.Range, PartitionAssignmentStrategy.CooperativeSticky })
                output.WriteLine($"run {run}: {strategy} longest gap {await LongestGapAsync(strategy):F0} ms");
    }

    async Task<double> LongestGapAsync(PartitionAssignmentStrategy strategy)
    {
        var topic = await CreateTopicAsync(4);
        var group = $"g-{Guid.NewGuid():N}";
        using var cts = new CancellationTokenSource();
        var producing = Task.Run(async () =>
        {
            using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers, LingerMs = 0 }).Build();
            for (var i = 0; !cts.IsCancellationRequested; i++)
            {
                producer.Produce(topic, new Message<string, string> { Key = $"order-{i}", Value = "x" });
                await Task.Delay(1);
            }
            producer.Flush(TimeSpan.FromSeconds(5));
        });

        using var a = new Member(infra.KafkaBootstrapServers, topic, group, strategy);
        await a.WaitForAssignmentAsync(4);
        await Task.Delay(2000);
        var joined = a.Clock.Elapsed;
        using (var b = new Member(infra.KafkaBootstrapServers, topic, group, strategy))
        {
            await a.WaitForAssignmentAsync(2);
            await b.WaitForAssignmentAsync(2);
            await Task.Delay(2000);
        }
        cts.Cancel();
        await producing;

        var times = a.ConsumedAt.Where(t => t >= joined).Order().ToList();
        return times.Zip(times.Skip(1), (x, y) => (y - x).TotalMilliseconds).DefaultIfEmpty(0).Max();
    }

    async Task<string> CreateTopicAsync(int partitions)
    {
        var topic = $"rebalance-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return topic;
    }

    sealed record RebalanceEvent(string Kind, List<int> Partitions)
    {
        public string Summary => $"{Kind} {Partitions.Count}";
        public override string ToString() => $"{Kind} [{string.Join(",", Partitions)}]";
    }

    /// <summary>One group member with its own poll loop, recording what its rebalance handlers are given.</summary>
    sealed class Member : IDisposable
    {
        readonly IConsumer<string, string> _consumer;
        readonly CancellationTokenSource _stop = new();
        readonly Task _loop;
        readonly object _gate = new();
        readonly List<RebalanceEvent> _events = [];
        readonly HashSet<int> _assignment = [];

        public Stopwatch Clock { get; } = Stopwatch.StartNew();
        public ConcurrentQueue<TimeSpan> ConsumedAt { get; } = new();
        public ConcurrentQueue<string> Errors { get; } = new();

        public List<RebalanceEvent> Events { get { lock (_gate) return [.. _events]; } }
        public List<int> Assignment { get { lock (_gate) return [.. _assignment]; } }

        public Member(string bootstrap, string topic, string group, PartitionAssignmentStrategy strategy)
        {
            _consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
                {
                    BootstrapServers = bootstrap,
                    GroupId = group,
                    AutoOffsetReset = AutoOffsetReset.Latest,
                    PartitionAssignmentStrategy = strategy,
                })
                .SetPartitionsAssignedHandler((_, partitions) => Record("assigned", partitions, add: true))
                .SetPartitionsRevokedHandler((_, partitions) => Record("revoked", partitions.Select(p => p.TopicPartition).ToList(), add: false))
                .SetErrorHandler((_, e) => Errors.Enqueue($"{e.Code}: {e.Reason}"))
                .Build();
            _consumer.Subscribe(topic);
            _loop = Task.Factory.StartNew(Poll, TaskCreationOptions.LongRunning);
        }

        void Record(string kind, List<TopicPartition> partitions, bool add)
        {
            lock (_gate)
            {
                _events.Add(new RebalanceEvent(kind, partitions.Select(p => p.Partition.Value).Order().ToList()));
                foreach (var p in partitions)
                    if (add) _assignment.Add(p.Partition.Value); else _assignment.Remove(p.Partition.Value);
            }
        }

        void Poll()
        {
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    if (_consumer.Consume(TimeSpan.FromMilliseconds(100)) is { Message: not null })
                        ConsumedAt.Enqueue(Clock.Elapsed);
                }
                catch (ConsumeException e) { Errors.Enqueue($"{e.Error.Code}: {e.Error.Reason}"); }
                catch (KafkaException e) { Errors.Enqueue($"{e.Error.Code}: {e.Error.Reason}"); }
            }
        }

        public async Task WaitForAssignmentAsync(int count)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (Assignment.Count != count)
            {
                if (DateTime.UtcNow > deadline)
                    throw new TimeoutException($"expected {count} partitions, have {Assignment.Count}; events: {string.Join(" | ", Events)}; errors: {string.Join(" | ", Errors)}");
                await Task.Delay(50);
            }
        }

        public void Dispose()
        {
            _stop.Cancel();
            _loop.Wait();
            _consumer.Close();
            _consumer.Dispose();
        }
    }
}
