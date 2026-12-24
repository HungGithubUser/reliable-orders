using System.Diagnostics;
using System.Runtime.CompilerServices;
using Confluent.Kafka;
using Npgsql;

namespace Orders.Tests;

/// <summary>Starts the shared PostgreSQL and Kafka before the first test, with the same images and CPU limits as the local runs.</summary>
internal static class LabSetup
{
    [ModuleInitializer]
    internal static void Start()
    {
        Docker("run -d --name lab-pg --cpus 0.4 -p 127.0.0.1:55413:5432 -e POSTGRES_PASSWORD=pw postgres:17-alpine");
        Docker("run -d --name lab-kafka --cpus 0.6 -p 127.0.0.1:59413:59413 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller"
            + " -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:59413,CONTROLLER://localhost:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:59413"
            + " -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER"
            + " -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0"
            + " -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk confluentinc/cp-kafka:7.7.1");
        const string pg = "Host=127.0.0.1;Port=55413;Username=postgres;Password=pw", kafka = "127.0.0.1:59413";
        Environment.SetEnvironmentVariable("ORDERS_TEST_POSTGRES", pg);
        Environment.SetEnvironmentVariable("ORDERS_TEST_KAFKA", kafka);
        Wait(() => { using var c = new NpgsqlConnection(pg); c.Open(); });
        Wait(() => { using var a = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka }).Build(); a.GetMetadata(TimeSpan.FromSeconds(5)); });
    }

    private static void Docker(string args)
    {
        using var p = Process.Start("docker", args);
        p.WaitForExit();
        if (p.ExitCode != 0) throw new InvalidOperationException("docker " + args);
    }

    private static void Wait(Action ready)
    {
        for (var i = 0; ; i++)
        {
            try { ready(); return; }
            catch when (i < 60) { Thread.Sleep(1000); }
        }
    }
}
