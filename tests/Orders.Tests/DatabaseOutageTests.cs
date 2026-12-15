using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Orders.Tests;

/// <summary>
/// Finding F1 of the sample reliability review: a database outage should delay message
/// processing, not dead-letter healthy messages or stop the service.
/// </summary>
public class DatabaseOutageTests : IAsyncLifetime
{
    private PostgreSqlContainer _postgres = null!;
    private KafkaContainer _kafka = null!;
    private KafkaOptions _options = null!;
    private WebApplicationFactory<Program> _app = null!;

    public async Task InitializeAsync()
    {
        _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());

        _options = new KafkaOptions
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            Topic = $"orders-{Guid.NewGuid():N}",
            ConsumerGroup = $"order-summaries-{Guid.NewGuid():N}",
        };
        _app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", _postgres.GetConnectionString());
            web.UseSetting("Kafka:BootstrapServers", _options.BootstrapServers);
            web.UseSetting("Kafka:Topic", _options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", _options.ConsumerGroup);
        });
        _app.CreateClient(); // start the app
    }

    [Fact]
    public async Task A_short_database_outage_does_not_stop_the_service()
    {
        var lifetime = _app.Services.GetRequiredService<IHostApplicationLifetime>();

        await _postgres.StopAsync(); // the database goes away; connections are refused

        await ProduceOrderPlacedAsync(Guid.NewGuid());

        await Task.Delay(TimeSpan.FromSeconds(15)); // a short outage: the consumer sees the message during it

        Assert.False(lifetime.ApplicationStopping.IsCancellationRequested,
            "The service stopped because the database was unavailable for 15 seconds");
    }

    [Fact]
    public async Task A_message_received_during_a_database_outage_is_applied_after_it_recovers()
    {
        var client = _app.CreateClient();
        await _postgres.PauseAsync(); // the database freezes: queries hang until they time out

        var id = Guid.NewGuid();
        await ProduceOrderPlacedAsync(id);
        await Task.Delay(TimeSpan.FromSeconds(20)); // the consumer receives the message during the outage

        await _postgres.UnpauseAsync();

        var deadline = DateTime.UtcNow.AddSeconds(90);
        while ((await client.GetAsync($"/orders/{id}")).StatusCode != System.Net.HttpStatusCode.OK)
        {
            Assert.True(DateTime.UtcNow < deadline, "The message was not applied after the database recovered");
            await Task.Delay(500);
        }

        await using var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using var cmd = db.CreateCommand("select count(*) from dead_letters");
        Assert.Equal(0L, (long)(await cmd.ExecuteScalarAsync())!); // an outage is not the message's fault
    }

    private async Task ProduceOrderPlacedAsync(Guid id)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        await producer.ProduceAsync(_options.Topic, new Message<string, string>
        {
            Key = id.ToString(),
            Value = EventSerializer.Serialize(new OrderPlaced(id, "c-1", 10m, DateTimeOffset.UtcNow)),
            Headers = new Headers
            {
                { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
                { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
            },
        });
    }

    public async Task DisposeAsync()
    {
        try { await _app.DisposeAsync(); } catch (Exception) { /* the host may already have stopped */ }
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}
