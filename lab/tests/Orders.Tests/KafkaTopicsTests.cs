using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Orders.Api.Messaging;
using Testcontainers.Kafka;

namespace Orders.Tests;

public class KafkaTopicsTests
{
    [Fact]
    public async Task The_topic_gets_the_replication_factor_the_cluster_is_configured_with()
    {
        // One broker that wants three replicas: it cannot create the topic, and its refusal shows that its own default was used.
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithEnvironment("KAFKA_DEFAULT_REPLICATION_FACTOR", "3").Build();
        await kafka.StartAsync();

        var error = await Assert.ThrowsAsync<CreateTopicsException>(() =>
            KafkaTopics.EnsureAsync(new KafkaOptions { BootstrapServers = kafka.GetBootstrapAddress() }));

        Assert.Equal(ErrorCode.InvalidReplicationFactor, error.Results.Single().Error.Code);
    }
}
