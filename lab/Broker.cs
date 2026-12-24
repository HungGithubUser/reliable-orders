using System.Net;
using System.Net.Sockets;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;

namespace D48.KafkaTimedOut;

// One Kafka broker on host ports that stay the same after a restart. It has two listeners: Direct, and one that is
// advertised as the address of a proxy inside the test, so that a client that starts at the proxy stays on the proxy.
public sealed class Broker : IAsyncDisposable
{
    readonly IContainer _container;
    readonly int _direct = FreePort(), _behindProxy = FreePort();
    public AnswerDroppingProxy Proxy { get; }
    public string Direct => $"127.0.0.1:{_direct}";

    public Broker()
    {
        Proxy = new AnswerDroppingProxy(_behindProxy);
        _container = new ContainerBuilder("confluentinc/cp-kafka:7.7.1").WithName($"d48-kafka-timed-out-{Guid.NewGuid():N}")
            .WithPortBinding(_direct, 9092).WithPortBinding(_behindProxy, 9094)
            .WithEnvironment(new Dictionary<string, string>
            {
                ["CLUSTER_ID"] = "4L6g3nShT-eMCtK--X86sw", ["KAFKA_NODE_ID"] = "1", ["KAFKA_PROCESS_ROLES"] = "broker,controller",
                ["KAFKA_CONTROLLER_QUORUM_VOTERS"] = "1@localhost:9093", ["KAFKA_CONTROLLER_LISTENER_NAMES"] = "CONTROLLER",
                ["KAFKA_LISTENERS"] = "DIRECT://0.0.0.0:9092,PROXIED://0.0.0.0:9094,CONTROLLER://0.0.0.0:9093",
                ["KAFKA_ADVERTISED_LISTENERS"] = $"DIRECT://127.0.0.1:{_direct},PROXIED://127.0.0.1:{Proxy.Port}",
                ["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"] = "DIRECT:PLAINTEXT,PROXIED:PLAINTEXT,CONTROLLER:PLAINTEXT",
                ["KAFKA_INTER_BROKER_LISTENER_NAME"] = "DIRECT", ["KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR"] = "1",
                ["KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS"] = "0", ["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] = "false",
                ["KAFKA_HEAP_OPTS"] = "-Xmx512m",
            }).Build();
    }

    // Started = the broker answers and the topic exists.
    public async Task StartAsync(string topic)
    {
        await _container.StartAsync();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Direct }).SetLogHandler((_, _) => { }).Build();
        for (var until = DateTime.UtcNow.AddSeconds(90); ;)
            try
            {
                await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
                return;
            }
            catch (CreateTopicsException e) when (e.Results[0].Error.Code == ErrorCode.TopicAlreadyExists) { return; }
            catch (KafkaException) when (DateTime.UtcNow < until) { await Task.Delay(500); }
    }

    public Task PauseAsync() => _container.PauseAsync();
    public Task UnpauseAsync() => _container.UnpauseAsync();
    public async Task KillAsync()
    {
        using var docker = TestcontainersSettings.OS.DockerEndpointAuthConfig!.GetDockerClientBuilder().Build();
        await docker.Containers.KillContainerAsync(_container.Id, new ContainerKillParameters { Signal = "SIGKILL" });
        for (var until = DateTime.UtcNow.AddSeconds(20); (await docker.Containers.InspectContainerAsync(_container.Id)).State!.Running;)
            await (DateTime.UtcNow < until ? Task.Delay(200) : throw new TimeoutException("still running after SIGKILL"));
    }

    // All values in the topic, read with a new consumer straight from the broker up to the current end.
    public List<string> ReadTopic(string topic)
    {
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = Direct, GroupId = $"read-{Guid.NewGuid():N}" }).Build();
        var partition = new TopicPartition(topic, 0);
        var end = consumer.QueryWatermarkOffsets(partition, TimeSpan.FromSeconds(20)).High.Value;
        consumer.Assign(new TopicPartitionOffset(partition, Offset.Beginning));
        List<string> values = [];
        for (var until = DateTime.UtcNow.AddSeconds(30); values.Count < end;)
        {
            if (DateTime.UtcNow > until) throw new TimeoutException($"read {values.Count} of {end}");
            if (consumer.Consume(TimeSpan.FromSeconds(1)) is { } r) values.Add(r.Message.Value);
        }
        return values;
    }

    static int FreePort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        try { return ((IPEndPoint)l.LocalEndpoint).Port; } finally { l.Stop(); }
    }

    public async ValueTask DisposeAsync() { Proxy.Dispose(); await _container.DisposeAsync(); }
}

// Passes every byte on in both directions, until DropAnswers is on: then the requests still reach the broker, the answers do not come back.
public sealed class AnswerDroppingProxy : IDisposable
{
    readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    readonly int _target;
    volatile bool _drop;
    int _connections;
    public int Port { get; }
    public int Connections => Volatile.Read(ref _connections);
    public bool DropAnswers { get => _drop; set => _drop = value; }

    public AnswerDroppingProxy(int target)
    {
        _target = target;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = AcceptAsync();
    }

    async Task AcceptAsync()
    {
        try { while (true) _ = ServeAsync(await _listener.AcceptTcpClientAsync()); }
        catch (Exception e) when (e is SocketException or ObjectDisposedException) { }
    }

    async Task ServeAsync(TcpClient client)
    {
        Interlocked.Increment(ref _connections);
        using var server = new TcpClient();
        using (client)
            try
            {
                await server.ConnectAsync(IPAddress.Loopback, _target);
                client.NoDelay = server.NoDelay = true;
                await Task.WhenAny(PumpAsync(client.GetStream(), server.GetStream(), false), PumpAsync(server.GetStream(), client.GetStream(), true));
            }
            catch (Exception e) when (e is IOException or SocketException or ObjectDisposedException) { }
    }

    async Task PumpAsync(NetworkStream from, NetworkStream to, bool answers)
    {
        var buffer = new byte[65536];
        var dropping = false;   // once a connection has lost an answer it never sends one again: half an answer would be garbage
        try
        {
            for (int n; (n = await from.ReadAsync(buffer)) > 0;)
                if (!(dropping |= answers && _drop)) await to.WriteAsync(buffer.AsMemory(0, n));
        }
        catch (Exception e) when (e is IOException or SocketException or ObjectDisposedException) { }
    }

    public void Dispose() => _listener.Stop();
}
