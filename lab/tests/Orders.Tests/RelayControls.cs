using System.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>Lab only. The sequential relay with linger.ms=0, batches of 100 and durable PostgreSQL is the baseline;
/// every other row changes one thing. Three rounds, each starting at another row, after one drain that is not counted.</summary>
[Collection(nameof(InfrastructureCollection))]
public class RelayControls(Infrastructure infra, ITestOutputHelper output)
{
    private static readonly int Rows = int.Parse(Environment.GetEnvironmentVariable("CONTROL_ROWS") ?? "10000");
    private const int EventsPerOrder = 5;

    private sealed class NoBroker : IMessagePublisher
    {
        public Task PublishAsync(OutboxMessage message, CancellationToken ct) => Task.CompletedTask;
    }

    [BenchmarkFact]
    public async Task What_sets_the_rate_without_linger()
    {
        await using var offContainer = new PostgreSqlBuilder("postgres:17-alpine").Build(); // Testcontainers' own defaults
        await offContainer.StartAsync();
        await using var off = NpgsqlDataSource.Create(offContainer.GetConnectionString());
        await new Schema(off).EnsureAsync();
        output.WriteLine($"processors: {Environment.ProcessorCount}");
        output.WriteLine($"baseline database: {await SettingsAsync(infra.Db)}");
        output.WriteLine($"other database: {await SettingsAsync(off)}");

        var cases = new (string Name, Func<Task<double>> Run)[]
        {
            ("baseline: batch 100, linger 0, durable", () => RelayAsync(infra.Db, 100)),
            ("database not durable", () => RelayAsync(off, 100)),
            ("batch 10", () => RelayAsync(infra.Db, 10)),
            ("batch 500", () => RelayAsync(infra.Db, 500)),
            ("all processors busy", () => BusyAsync(() => RelayAsync(infra.Db, 100))),
            ("broker fsync per message", () => RelayAsync(infra.Db, 100, flushEveryMessage: true)),
            ("no database, only the producer", ProducerOnlyAsync),
            ("no broker, only the database", () => RelayAsync(infra.Db, 100, new NoBroker())),
        };

        await RelayAsync(infra.Db, 100); // warm-up, not counted
        for (var round = 1; round <= 3; round++)
            for (var i = 0; i < cases.Length; i++)
            {
                var c = cases[(i + (round - 1) * 3) % cases.Length];
                var s = await c.Run();
                output.WriteLine($"CONTROL round {round} | {c.Name} | {s:F2} s | {Rows / s:F0} msg/s | {s * 1000 / Rows:F3} ms per message");
            }
    }

    private async Task<double> RelayAsync(NpgsqlDataSource db, int batch, IMessagePublisher? fake = null, bool flushEveryMessage = false)
    {
        var options = infra.NewKafkaOptions();
        options.LingerMs = 0;
        await CreateTopicAsync(options, flushEveryMessage);
        using var kafka = new KafkaPublisher(options);
        var publisher = fake ?? kafka;
        var relay = new OutboxRelay(db, publisher, NullLogger<OutboxRelay>.Instance);
        await SeedAsync(db);
        await publisher.PublishAsync(new OutboxMessage(Guid.NewGuid(), Guid.NewGuid(), "Warmup", "{}"), default);

        var clock = Stopwatch.StartNew();
        int n, published = 0;
        while ((n = await relay.PublishBatchAsync(batch, default)) > 0) published += n;
        clock.Stop();
        Assert.Equal(Rows, published);
        return clock.Elapsed.TotalSeconds;
    }

    private async Task<double> ProducerOnlyAsync()
    {
        var options = infra.NewKafkaOptions();
        options.LingerMs = 0;
        await CreateTopicAsync(options, false);
        using var publisher = new KafkaPublisher(options);
        var messages = Enumerable.Range(0, Rows).Select(i => new OutboxMessage(Guid.NewGuid(), Guid.NewGuid(), "OrderNoted", Payload(i / EventsPerOrder, i))).ToList();
        await publisher.PublishAsync(new OutboxMessage(Guid.NewGuid(), Guid.NewGuid(), "Warmup", "{}"), default);
        var clock = Stopwatch.StartNew();
        await publisher.PublishManyAsync(messages, default);
        return clock.Elapsed.TotalSeconds;
    }

    private static async Task<double> BusyAsync(Func<Task<double>> run)
    {
        var burners = Enumerable.Range(0, Environment.ProcessorCount)
            .Select(_ => Process.Start("sh", ["-c", "while :; do :; done"])).ToList();
        try { return await run(); }
        finally { foreach (var b in burners) { b.Kill(); b.Dispose(); } }
    }

    private static async Task CreateTopicAsync(KafkaOptions options, bool flushEveryMessage)
    {
        using var admin = new Confluent.Kafka.AdminClientBuilder(new Confluent.Kafka.AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new Confluent.Kafka.Admin.TopicSpecification
        {
            Name = options.Topic, NumPartitions = options.Partitions, ReplicationFactor = 1,
            Configs = flushEveryMessage ? new Dictionary<string, string> { ["flush.messages"] = "1" } : null,
        }]);
    }

    private static string Payload(int order, int e) =>
        $$"""{"orderId":"{{Guid.NewGuid()}}","note":"event {{e}} of order {{order}}, padded to a realistic size ............................................................"}""";

    private static async Task SeedAsync(NpgsqlDataSource db)
    {
        await using var conn = await db.OpenConnectionAsync();
        await using (var clear = new NpgsqlCommand("truncate outbox", conn)) await clear.ExecuteNonQueryAsync();
        var streams = Enumerable.Range(0, Rows / EventsPerOrder).Select(_ => Guid.NewGuid()).ToArray();
        await using var importer = await conn.BeginBinaryImportAsync("copy outbox (id, stream_id, type, payload, created_at) from stdin (format binary)");
        var start = DateTime.UtcNow.AddMinutes(-10);
        for (var i = 0; i < Rows; i++)
        {
            await importer.StartRowAsync();
            await importer.WriteAsync(Guid.NewGuid(), NpgsqlTypes.NpgsqlDbType.Uuid);
            await importer.WriteAsync(streams[i % streams.Length], NpgsqlTypes.NpgsqlDbType.Uuid);
            await importer.WriteAsync("OrderNoted", NpgsqlTypes.NpgsqlDbType.Text);
            await importer.WriteAsync(Payload(i % streams.Length, i / streams.Length), NpgsqlTypes.NpgsqlDbType.Jsonb);
            await importer.WriteAsync(start.AddMilliseconds(i), NpgsqlTypes.NpgsqlDbType.TimestampTz);
        }
        await importer.CompleteAsync();
    }

    private static async Task<string> SettingsAsync(NpgsqlDataSource db)
    {
        await using var cmd = db.CreateCommand("select string_agg(name || '=' || setting, ' ' order by name) from pg_settings where name in ('fsync','full_page_writes','synchronous_commit')");
        return (string)(await cmd.ExecuteScalarAsync())!;
    }
}
