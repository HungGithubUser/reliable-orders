using System.Net;
using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

[assembly: CollectionBehavior(DisableTestParallelization = true)] // several tests measure time

namespace SampleReview.Tests;

/// <summary>
/// Runs the real service against a real PostgreSQL and Kafka of the test's own, so a test can break them freely.
/// A failure that shows a finding of the report starts with "Finding F1:" to "Finding F7:". Any other failure is a problem
/// with the test run itself, such as Docker not running.
/// </summary>
public abstract class ReviewTest : IAsyncLifetime
{
    protected PostgreSqlContainer Postgres { get; private set; } = null!;
    protected KafkaContainer Kafka { get; private set; } = null!;
    protected NpgsqlDataSource Db { get; private set; } = null!;
    protected KafkaOptions Options { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        Postgres = Configure(new PostgreSqlBuilder("postgres:17-alpine")).Build();
        Kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await Task.WhenAll(Postgres.StartAsync(), Kafka.StartAsync());
        Db = NpgsqlDataSource.Create(Postgres.GetConnectionString());
        Options = new KafkaOptions { BootstrapServers = Kafka.GetBootstrapAddress() };
    }

    protected virtual PostgreSqlBuilder Configure(PostgreSqlBuilder postgres) => postgres;

    /// <summary>One replica of the service. It starts with the first CreateClient().</summary>
    protected WebApplicationFactory<Program> NewReplica(Action<IWebHostBuilder>? configure = null) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", Postgres.GetConnectionString());
            web.UseSetting("Kafka:BootstrapServers", Options.BootstrapServers);
            web.UseSetting("Kafka:Topic", Options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", Options.ConsumerGroup);
            configure?.Invoke(web);
        });

    protected static async Task PlaceAsync(HttpClient http, Guid id) =>
        Assert.Equal(HttpStatusCode.Accepted, (await http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m })).StatusCode);

    protected static async Task PayAsync(HttpClient http, Guid id) =>
        Assert.Equal(HttpStatusCode.Accepted, (await http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-1" })).StatusCode);

    /// <summary>What a customer sees: the status in the read model, or null if the order is not there.</summary>
    protected static async Task<string?> StatusAsync(HttpClient http, Guid id)
    {
        var response = await http.GetAsync($"/orders/{id}");
        return response.IsSuccessStatusCode ? (await response.Content.ReadFromJsonAsync<OrderSummary>())!.Status : null;
    }

    /// <summary>Places one order and waits until it went through the outbox, Kafka and the consumer.</summary>
    protected static async Task WarmUpAsync(HttpClient http)
    {
        var id = Guid.NewGuid();
        await PlaceAsync(http, id);
        Assert.True(await WithinAsync(60, async () => await StatusAsync(http, id) == "Placed"), "The service did not start working");
    }

    protected static Message<string, string> OrderPlacedMessage(Guid orderId) => new()
    {
        Key = orderId.ToString(),
        Value = EventSerializer.Serialize(new OrderPlaced(orderId, "c-1", 10m, DateTimeOffset.UtcNow)),
        Headers = new Headers
        {
            { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
            { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
        },
    };

    protected async Task<T> QueryAsync<T>(string sql, params object[] args)
    {
        await using var cmd = Db.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    protected async Task ExecuteAsync(string sql)
    {
        await using var cmd = Db.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync();
    }

    protected static async Task<bool> WithinAsync(int seconds, Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < deadline)
        {
            if (await condition()) return true;
            await Task.Delay(100);
        }
        return false;
    }

    public async Task DisposeAsync()
    {
        await Db.DisposeAsync();
        await Kafka.DisposeAsync();
        await Postgres.DisposeAsync();
    }
}
