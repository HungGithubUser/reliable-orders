using System.Diagnostics.Metrics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Orders.Api.Messaging;

/// <summary>
/// How many messages each partition is behind, and whether the consumer still gets anywhere. The numbers come from the broker, not
/// from the consumer: so it does not matter whether the consumer hangs, is paused, waits for the database or has stopped.
/// Every instance reads the whole group, so all of them report the same numbers.
/// The health check looks at progress, not at the size of the lag: a busy hour or a rebuild of the read model is no fault.
/// Apart from ReliabilityMonitor, because these numbers matter most while the database is away.
/// </summary>
public sealed class ConsumerLagMonitor : BackgroundService, IHealthCheck
{
    /// <param name="Committed">The group's committed offset; negative if it never committed one.</param>
    /// <param name="WaitingSince">When messages were first seen waiting at this committed offset.</param>
    public sealed record PartitionLag(long Messages, long Committed, DateTimeOffset WaitingSince);
    public sealed record Snapshot(IReadOnlyDictionary<int, PartitionLag> Partitions, DateTimeOffset ReadAt);

    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(5);
    private readonly KafkaOptions _kafka;
    private readonly ReliabilityMonitorOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger<ConsumerLagMonitor> _log;
    private volatile Snapshot? _snapshot;

    public ConsumerLagMonitor(KafkaOptions kafka, TimeProvider time, ILogger<ConsumerLagMonitor> log, IMeterFactory meters, ReliabilityMonitorOptions? options = null)
    {
        _kafka = kafka;
        _time = time;
        _log = log;
        _options = options ?? new ReliabilityMonitorOptions();
        // No measurement at all while the lag is unknown: a 0 would look like a consumer that keeps up.
        meters.Create(ReliabilityMonitor.MeterName).CreateObservableGauge("orders.consumer.lag",
            () => Fresh()?.Partitions.Select(p => new Measurement<long>(p.Value.Messages, new KeyValuePair<string, object?>("partition", p.Key))) ?? [],
            "{message}", "Messages in the partition that the consumer group has not committed yet");
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.BootstrapServers }).Build();
        using var timer = new PeriodicTimer(_options.RefreshInterval, _time);
        do
        {
            try { await RefreshAsync(admin).WaitAsync(ct); } // the client's calls take no token, and a Kafka that is away must not delay the shutdown
            catch (Exception ex) when (!ct.IsCancellationRequested) { _log.LogWarning(ex, "Could not read the consumer lag"); }
        } while (await timer.WaitForNextTickAsync(ct));
    }

    public async Task RefreshAsync(IAdminClient admin)
    {
        var topic = await admin.DescribeTopicsAsync(TopicCollection.OfTopicNames([_kafka.Topic]), new DescribeTopicsOptions { RequestTimeout = RequestTimeout });
        var partitions = topic.TopicDescriptions.Single().Partitions.Select(p => new TopicPartition(_kafka.Topic, p.Partition)).ToList();
        var group = await admin.ListConsumerGroupOffsetsAsync([new ConsumerGroupTopicPartitions(_kafka.ConsumerGroup, partitions)],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = RequestTimeout });
        var committed = group.Single().Partitions.ToDictionary(p => p.Partition.Value, p => p.Offset.Value);
        var first = await OffsetsAsync(admin, partitions, OffsetSpec.Earliest());
        var end = await OffsetsAsync(admin, partitions, OffsetSpec.Latest());

        // After a time without readings (Kafka was away), the waiting starts again: the consumer could not get anywhere either.
        var now = _time.GetUtcNow();
        var before = Fresh()?.Partitions;
        _snapshot = new Snapshot(partitions.Select(p => p.Partition.Value).ToDictionary(p => p, p =>
        {
            // Without a committed offset, or with one that Kafka does not have (retention deleted it, or the topic was created again),
            // the consumer starts at the first message (AutoOffsetReset.Earliest), so all of them wait.
            var lag = end[p] - (committed[p] >= first[p] && committed[p] <= end[p] ? committed[p] : first[p]);
            var waiting = before?.GetValueOrDefault(p) is { Messages: > 0 } b && b.Committed == committed[p] ? b.WaitingSince : now;
            return new PartitionLag(lag, committed[p], waiting);
        }), now);
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        if (Fresh() is not { } s)
            return Task.FromResult(HealthCheckResult.Degraded("Consumer lag unknown: Kafka gave no recent answer"));

        var data = new Dictionary<string, object> { ["consumer_lag"] = s.Partitions.ToDictionary(p => p.Key, p => p.Value.Messages) };
        var stuck = s.Partitions.Where(p => p.Value.Messages > 0 && s.ReadAt - p.Value.WaitingSince >= _options.ConsumerStuckAfter)
            .Select(p => $"partition {p.Key} is {p.Value.Messages} message(s) behind and has not moved for {(s.ReadAt - p.Value.WaitingSince).TotalMinutes:F0} min").ToList();
        return Task.FromResult(stuck.Count > 0
            ? HealthCheckResult.Degraded($"The consumer is stuck: {string.Join("; ", stuck)}", data: data)
            : HealthCheckResult.Healthy("The consumer is moving or has nothing to do", data));
    }

    private Snapshot? Fresh() => _snapshot is { } s && _time.GetUtcNow() - s.ReadAt <= _options.StaleAfter ? s : null;

    private static async Task<Dictionary<int, long>> OffsetsAsync(IAdminClient admin, List<TopicPartition> partitions, OffsetSpec spec)
    {
        var result = await admin.ListOffsetsAsync(partitions.Select(p => new TopicPartitionOffsetSpec { TopicPartition = p, OffsetSpec = spec }),
            new ListOffsetsOptions { RequestTimeout = RequestTimeout });
        return result.ResultInfos.ToDictionary(r => r.TopicPartitionOffsetError.Partition.Value, r => r.TopicPartitionOffsetError.Offset.Value);
    }
}
