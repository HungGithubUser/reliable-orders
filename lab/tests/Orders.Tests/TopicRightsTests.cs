using System.Net;
using System.Net.Http.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Orders.Api.Messaging;
using Testcontainers.Kafka;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class TopicRightsTests(Infrastructure infra)
{
    /// <summary>Common in a company: a platform team creates the topics, and a service may only read and write them.</summary>
    [Fact]
    public async Task Without_the_right_to_create_topics_the_service_starts_and_uses_the_topic_that_exists()
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        await using var broker = new KafkaBuilder("apache/kafka:3.9.1")
            .WithEnvironment("KAFKA_AUTHORIZER_CLASS_NAME", "org.apache.kafka.metadata.authorizer.StandardAuthorizer")
            .WithEnvironment("KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND", "true")
            .Build();
        await broker.StartAsync();
        var kafka = infra.NewKafkaOptions();
        kafka.BootstrapServers = broker.GetBootstrapAddress();
        await Infrastructure.CreateTopicAsync(kafka);

        // Without a login every client is ANONYMOUS, the broker itself too: it keeps all other rights.
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        await admin.CreateAclsAsync([
            Acl(ResourceType.Broker, "kafka-cluster", AclOperation.Create, AclPermissionType.Deny),
            Acl(ResourceType.Broker, "kafka-cluster", AclOperation.All, AclPermissionType.Allow),
            Acl(ResourceType.Topic, kafka.Topic, AclOperation.Read, AclPermissionType.Allow),
            Acl(ResourceType.Topic, kafka.Topic, AclOperation.Write, AclPermissionType.Allow), // both include Describe
        ]);
        var refused = await Assert.ThrowsAsync<CreateTopicsException>(async () =>
        {
            for (var i = 0; i < 50; i++) // until the rules are active; before that the answer is TopicAlreadyExists
            {
                try { await admin.CreateTopicsAsync([new TopicSpecification { Name = kafka.Topic, NumPartitions = 3, ReplicationFactor = 1 }]); }
                catch (CreateTopicsException ex) when (ex.Results[0].Error.Code == ErrorCode.TopicAlreadyExists) { await Task.Delay(200); }
            }
        });
        Assert.Equal(ErrorCode.TopicAuthorizationFailed, refused.Results[0].Error.Code);

        await using var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        });
        var http = app.CreateClient(); // starts the app
        var order = Guid.NewGuid();
        Assert.Equal(HttpStatusCode.Accepted, (await http.PutAsJsonAsync($"/orders/{order}", new { customerId = "c-1", amount = 10m })).StatusCode);

        // The read model has the order: it was sent to the topic and read from it.
        for (var deadline = DateTime.UtcNow.AddSeconds(60); (await http.GetAsync($"/orders/{order}")).StatusCode != HttpStatusCode.OK; await Task.Delay(250))
            Assert.True(DateTime.UtcNow < deadline, "The order did not come back from Kafka in 60 s");
    }

    private static AclBinding Acl(ResourceType type, string name, AclOperation operation, AclPermissionType permission) => new()
    {
        Pattern = new ResourcePattern { Type = type, Name = name, ResourcePatternType = ResourcePatternType.Literal },
        Entry = new AccessControlEntry { Principal = "User:ANONYMOUS", Host = "*", Operation = operation, PermissionType = permission },
    };
}
