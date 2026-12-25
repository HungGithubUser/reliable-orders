using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.Kafka;

namespace Orders.Tests;

/// <summary>The outbox exists so that a broker outage does not stop orders: also not on an instance that starts during one.</summary>
[Collection(nameof(InfrastructureCollection))]
public class BrokerDownAtStartTests(Infrastructure infra)
{
    [Fact]
    public async Task An_instance_that_starts_without_a_broker_accepts_orders_stays_ready_and_delivers_them_later()
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        await using var broker = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await broker.StartAsync();
        var kafka = infra.NewKafkaOptions();
        kafka.BootstrapServers = broker.GetBootstrapAddress();
        await broker.PauseAsync();

        await using var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        });
        var http = app.CreateClient(); // starts the app

        var id = Guid.NewGuid();
        Assert.Equal(HttpStatusCode.Accepted, (await http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m })).StatusCode);

        // An event that has been waiting for 15 minutes: an alert, but no reason to take the instance out of the load balancer.
        var waiting = Guid.NewGuid();
        await infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload, created_at) values ($1, $2, $3, $4::jsonb, now() - interval '15 minutes')",
            Guid.NewGuid(), waiting, nameof(OrderPlaced), EventSerializer.Serialize(new OrderPlaced(waiting, "c-1", 10m, DateTimeOffset.UtcNow)));
        await app.Services.GetRequiredService<ReliabilityMonitor>().RefreshAsync(default);
        var ready = await http.GetAsync("/health/ready");
        Assert.Equal(HttpStatusCode.OK, ready.StatusCode);
        Assert.Equal("Degraded", (await ready.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("status").GetString());

        await broker.UnpauseAsync();
        foreach (var order in new[] { id, waiting })
        {
            var deadline = DateTime.UtcNow.AddSeconds(90);
            while ((await http.GetAsync($"/orders/{order}")).StatusCode != HttpStatusCode.OK)
            {
                Assert.True(DateTime.UtcNow < deadline, "The order was not delivered after the broker came back");
                await Task.Delay(500);
            }
        }

        // The topic was created as configured, not by the broker's auto-creation with its own number of partitions.
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        Assert.Equal(kafka.Partitions, admin.GetMetadata(kafka.Topic, TimeSpan.FromSeconds(10)).Topics.Single().Partitions.Count);
    }
}
