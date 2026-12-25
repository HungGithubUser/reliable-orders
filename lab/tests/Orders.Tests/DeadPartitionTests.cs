using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DotNet.Testcontainers.Builders;
using Microsoft.Extensions.Logging;
using Orders.Api.Messaging;
using System.Net;
using System.Net.Sockets;
using Testcontainers.Kafka;

namespace Orders.Tests;

/// <summary>Two brokers, a topic with one partition on each and no other replica, and then the second broker dies: its partition has no
/// leader, the other one works. The relay's batch stops at the row for the dead partition.</summary>
[Collection(nameof(InfrastructureCollection))]
public class DeadPartitionTests(Infrastructure infra)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Rows_confirmed_before_the_dead_partition_are_sent_once_and_rows_behind_it_wait(bool pipelined)
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        const string clusterId = "4L6g3nShT-eMCtK--X86sw", voters = "1@broker-1:9094";
        await using var network = new NetworkBuilder().Build();
        await using var broker1 = new KafkaBuilder("apache/kafka:3.9.1").WithNetwork(network).WithNetworkAliases("broker-1")
            .WithEnvironment("CLUSTER_ID", clusterId).WithEnvironment("KAFKA_CONTROLLER_QUORUM_VOTERS", voters).Build();
        await broker1.StartAsync();
        var port = FreePort();
        await using var broker2 = new ContainerBuilder("apache/kafka:3.9.1").WithNetwork(network).WithNetworkAliases("broker-2").WithPortBinding(port, 9092)
            .WithEnvironment("CLUSTER_ID", clusterId).WithEnvironment("KAFKA_CONTROLLER_QUORUM_VOTERS", voters)
            .WithEnvironment("KAFKA_NODE_ID", "2").WithEnvironment("KAFKA_PROCESS_ROLES", "broker")
            .WithEnvironment("KAFKA_LISTENERS", "PLAINTEXT://:9092,BROKER://:9093")
            .WithEnvironment("KAFKA_ADVERTISED_LISTENERS", $"PLAINTEXT://127.0.0.1:{port},BROKER://broker-2:9093")
            .WithEnvironment("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT")
            .WithEnvironment("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER").WithEnvironment("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .Build();
        await broker2.StartAsync();

        var options = infra.NewKafkaOptions();
        options.BootstrapServers = broker1.GetBootstrapAddress();
        options.PipelinedPublish = pipelined;
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        await UntilAsync(() => admin.GetMetadata(TimeSpan.FromSeconds(10)).Brokers.Count == 2, "The second broker did not join");
        await admin.CreateTopicsAsync([new TopicSpecification { Name = options.Topic, NumPartitions = 2, ReplicasAssignments = new() { [0] = [1], [1] = [2] } }]);
        await UntilAsync(() => Leaders() is [1, 2], "The partitions have no leaders");

        using var publisher = new KafkaPublisher(options);
        var log = new WarningCounter();
        var relay = new OutboxRelay(infra.Db, publisher, log);
        try
        {
            // While both brokers work: one row of each order, to see which partition an order goes to.
            var orders = Enumerable.Range(0, 20).Select(_ => Guid.NewGuid()).ToArray();
            foreach (var order in orders) await InsertAsync(order);
            Assert.Equal(orders.Length, await relay.PublishBatchAsync(OutboxRelay.BatchSize, default));
            var alive = ReadPartition0(options).Select(m => Guid.Parse(m.Key)).First();
            var dead = orders.Except(ReadPartition0(options).Select(m => Guid.Parse(m.Key))).First();

            await broker2.StopAsync();
            await UntilAsync(() => Leaders() is [1, -1], "The partition of the stopped broker still has a leader");

            Guid[] before = [await InsertAsync(alive), await InsertAsync(alive), await InsertAsync(alive)];
            await InsertAsync(dead);
            var behind = await InsertAsync(alive);
            await relay.StartAsync(default);
            await UntilAsync(() => log.Warnings >= 2, "The relay did not fail twice"); // each time after message.timeout.ms, 30 s
            await relay.StopAsync(default);

            var sent = ReadPartition0(options).Select(m => Guid.Parse(MessageHeaders.Read(m.Headers, MessageHeaders.MessageId))).ToList();
            Assert.Equal([1, 1, 1], before.Select(id => sent.Count(s => s == id)));
            // The limit in the README: this order's partition works, but its row is behind the failing one.
            Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where id = $1 and published_at is null", behind));
        }
        finally
        {
            await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        }

        int[] Leaders() => admin.GetMetadata(options.Topic, TimeSpan.FromSeconds(10)).Topics[0].Partitions.OrderBy(p => p.PartitionId).Select(p => p.Leader).ToArray();
    }

    private async Task<Guid> InsertAsync(Guid order)
    {
        var id = Guid.NewGuid();
        await infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload) values ($1, $2, 'OrderNoted', '{}')", id, order);
        return id;
    }

    private static async Task UntilAsync(Func<bool> condition, string otherwise)
    {
        for (var deadline = DateTime.UtcNow.AddSeconds(120); !condition(); await Task.Delay(250))
            Assert.True(DateTime.UtcNow < deadline, otherwise);
    }

    private static List<Message<string, string>> ReadPartition0(KafkaOptions options)
    {
        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers, GroupId = $"reader-{Guid.NewGuid():N}", EnablePartitionEof = true, EnableAutoCommit = false,
        }).Build();
        reader.Assign(new TopicPartitionOffset(options.Topic, 0, Offset.Beginning));
        var messages = new List<Message<string, string>>();
        while (true)
        {
            var result = reader.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("Partition 0 cannot be read");
            if (result.IsPartitionEOF) return messages;
            messages.Add(result.Message);
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class WarningCounter : ILogger<OutboxRelay>
    {
        private int _warnings;
        public int Warnings => Volatile.Read(ref _warnings);
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> formatter)
        {
            if (level == LogLevel.Warning) Interlocked.Increment(ref _warnings);
        }
    }
}
