using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Logging;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;
using Testcontainers.Kafka;

namespace Orders.Tests;

/// <summary>Shared set-up, after FaultInjectionTests: the real service on real PostgreSQL and Kafka. Every test has its own database and topic.</summary>
public abstract class S13 : IAsyncLifetime
{
    protected string Postgres = "";
    protected NpgsqlDataSource Db = null!;
    protected KafkaOptions Options = null!;

    public async Task InitializeAsync()
    {
        var server = Environment.GetEnvironmentVariable("ORDERS_TEST_POSTGRES")!;
        var name = $"s13_{Guid.NewGuid():N}";
        await using (var admin = NpgsqlDataSource.Create(server))
        await using (var create = admin.CreateCommand($"create database {name}")) await create.ExecuteNonQueryAsync();
        Postgres = new NpgsqlConnectionStringBuilder(server) { Database = name }.ConnectionString;
        Db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(Postgres) { ApplicationName = "test", CommandTimeout = 600 }.ConnectionString);
        await new Schema(Db).EnsureAsync();
        Options = new KafkaOptions
        {
            BootstrapServers = Environment.GetEnvironmentVariable("ORDERS_TEST_KAFKA")!,
            Topic = $"orders-{Guid.NewGuid():N}",
            ConsumerGroup = $"order-summaries-{Guid.NewGuid():N}",
        };
    }

    public virtual async Task DisposeAsync() => await Db.DisposeAsync();

    protected WebApplicationFactory<Program> NewApp(Action<IWebHostBuilder>? more = null) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", new NpgsqlConnectionStringBuilder(Postgres) { ApplicationName = "service" }.ConnectionString);
            web.UseSetting("Kafka:BootstrapServers", Options.BootstrapServers);
            web.UseSetting("Kafka:Topic", Options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", Options.ConsumerGroup);
            more?.Invoke(web);
        });

    /// <summary>A broker of the test's own, so that freezing it disturbs nothing else.</summary>
    protected async Task<KafkaContainer> StartOwnKafkaAsync()
    {
        var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1")
            .WithName($"s13-own-{Guid.NewGuid():N}"[..20])
            .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 500_000_000)
            .Build();
        await kafka.StartAsync();
        Options.BootstrapServers = kafka.GetBootstrapAddress();
        return kafka;
    }

    protected async Task<T> ScalarAsync<T>(string sql, params object[] args)
    {
        await using var cmd = Db.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        var value = await cmd.ExecuteScalarAsync();
        return value is null or DBNull ? default! : (T)value;
    }

    protected async Task ExecuteAsync(string sql, params object[] args)
    {
        await using var cmd = Db.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }

    protected static async Task<bool> WithinAsync(TimeSpan timeout, Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await condition()) return true;
            await Task.Delay(100);
        }
        return false;
    }

    protected static async Task PlaceAsync(HttpClient http, Guid id) =>
        Assert.Equal(HttpStatusCode.Accepted, (await http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m })).StatusCode);

    protected static async Task PayAsync(HttpClient http, Guid id) =>
        Assert.Equal(HttpStatusCode.Accepted, (await http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-1" })).StatusCode);

    protected static async Task<string?> StatusAsync(HttpClient http, Guid id)
    {
        var response = await http.GetAsync($"/orders/{id}");
        return response.IsSuccessStatusCode ? (await response.Content.ReadFromJsonAsync<OrderSummary>())!.Status : null;
    }

    protected Task<bool> ProcessedAsync(Guid id, int count) => WithinAsync(TimeSpan.FromSeconds(40), async () =>
        await ScalarAsync<long>("select count(*) from processed_messages where message_id in (select id from outbox where stream_id = $1)", id) == count);

    /// <summary>The event types of one order as they stand in the topic.</summary>
    protected List<string> TypesInTopic(Guid id)
    {
        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = Options.BootstrapServers, GroupId = $"reader-{Guid.NewGuid():N}", EnablePartitionEof = true,
        }).Build();
        reader.Assign(Enumerable.Range(0, Options.Partitions).Select(p => new TopicPartitionOffset(Options.Topic, p, Offset.Beginning)));
        var types = new List<string>();
        for (var ended = 0; ended < Options.Partitions;)
        {
            var result = reader.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("Could not read the topic");
            if (result.IsPartitionEOF) ended++;
            else if (result.Message.Key == id.ToString()) types.Add(MessageHeaders.Read(result.Message.Headers, MessageHeaders.Type));
        }
        return types;
    }

    protected static Message<string, string> PlacedMessage(Guid id) => new()
    {
        Key = id.ToString(),
        Value = EventSerializer.Serialize(new OrderPlaced(id, "c-1", 10m, DateTimeOffset.UtcNow)),
        Headers = new Headers
        {
            { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.CreateVersion7().ToString()) },
            { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
        },
    };
}

/// <summary>Keeps the relay's warnings with the time they were logged.</summary>
public sealed class RelayWarnings : ILoggerProvider, ILogger
{
    public ConcurrentQueue<DateTime> Times { get; } = new();
    private bool _relay;
    public ILogger CreateLogger(string category) => category.EndsWith(nameof(OutboxRelay)) ? new RelayWarnings(Times) : new RelayWarnings();
    public RelayWarnings() { }
    private RelayWarnings(ConcurrentQueue<DateTime> times) { Times = times; _relay = true; }
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel level) => _relay && level >= LogLevel.Warning;
    public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> format)
    {
        if (IsEnabled(level)) Times.Enqueue(DateTime.UtcNow);
    }
    public void Dispose() { }
}
