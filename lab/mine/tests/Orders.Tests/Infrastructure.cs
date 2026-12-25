using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Npgsql;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Flakemine.Tests;

/// <summary>
/// Starts real PostgreSQL and Kafka with Testcontainers.
/// Set ORDERS_TEST_POSTGRES and ORDERS_TEST_KAFKA to reuse running services instead (see docker-compose.yml).
/// </summary>
public sealed class Infrastructure : IAsyncLifetime
{
    private PostgreSqlContainer? _postgres;
    private KafkaContainer? _kafka;

    public string PostgresConnectionString { get; private set; } = "";
    public string KafkaBootstrapServers { get; private set; } = "";
    public NpgsqlDataSource Db { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        PostgresConnectionString = Environment.GetEnvironmentVariable("ORDERS_TEST_POSTGRES") ?? "";
        KafkaBootstrapServers = Environment.GetEnvironmentVariable("ORDERS_TEST_KAFKA") ?? "";

        if (PostgresConnectionString == "")
        {
            // Testcontainers starts PostgreSQL with these three off, which makes commits cheaper than on a real server.
            _postgres = new PostgreSqlBuilder("postgres:17-alpine")
                .WithCommand("-c", "fsync=on", "-c", "full_page_writes=on", "-c", "synchronous_commit=on")
                .Build();
            await _postgres.StartAsync();
            PostgresConnectionString = _postgres.GetConnectionString();
        }

        if (KafkaBootstrapServers == "")
        {
            _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
            await _kafka.StartAsync();
            KafkaBootstrapServers = _kafka.GetBootstrapAddress();
        }

        Db = NpgsqlDataSource.Create(PostgresConnectionString);
        await new Schema(Db).EnsureAsync();
    }

    public KafkaOptions NewKafkaOptions() => new()
    {
        BootstrapServers = KafkaBootstrapServers,
        Topic = $"orders-{Guid.NewGuid():N}",          // isolate tests from each other
        ConsumerGroup = $"order-summaries-{Guid.NewGuid():N}",
        Partitions = 3,
    };

    /// <summary>For a new broker, before the service starts. On a busy machine its first topic can take longer than the service waits:
    /// it then starts without the topic, and the test's own producer makes Kafka create it, with one partition instead of three.</summary>
    public static async Task CreateTopicAsync(KafkaOptions options)
    {
        for (var attempt = 1; ; attempt++)
        {
            try { await KafkaTopics.EnsureAsync(options); return; }
            catch (KafkaException ex) when (attempt < 6 && ex is not CreateTopicsException) { } // the broker was too slow
        }
    }

    public async Task<long> CountAsync(string sql, params object[] args)
    {
        await using var cmd = Db.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    public async Task ExecuteAsync(string sql, params object[] args)
    {
        await using var cmd = Db.CreateCommand(sql);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task DisposeAsync()
    {
        await Db.DisposeAsync();
        if (_kafka is not null) await _kafka.DisposeAsync();
        if (_postgres is not null) await _postgres.DisposeAsync();
    }
}

[CollectionDefinition(nameof(InfrastructureCollection))]
public sealed class InfrastructureCollection : ICollectionFixture<Infrastructure>;
