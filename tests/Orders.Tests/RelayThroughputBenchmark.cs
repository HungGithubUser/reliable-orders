using System.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// Measures how fast the outbox relay drains a backlog into a real Kafka broker,
/// awaiting each message (sequential) versus handing the producer the whole batch (pipelined).
/// Opt-in, because it takes a while and the numbers depend on the machine:
///   ORDERS_BENCH=1 dotnet test --filter "FullyQualifiedName~RelayThroughputBenchmark"
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class RelayThroughputBenchmark(Infrastructure infra, ITestOutputHelper output)
{
    private const int Orders = 2_000, EventsPerOrder = 5; // 10,000 outbox rows

    [Fact]
    public async Task Drain_a_backlog_sequential_vs_pipelined()
    {
        if (Environment.GetEnvironmentVariable("ORDERS_BENCH") != "1")
        {
            output.WriteLine("Skipped: set ORDERS_BENCH=1 to run the relay benchmark.");
            return;
        }

        foreach (var (pipelined, batchSize, linger) in new (bool, int, double?)[] { (false, 100, 5), (false, 100, 0), (true, 100, 5), (true, 500, 5), (false, 100, 5), (false, 100, 0), (true, 100, 5), (true, 500, 5) })
        {
            var options = infra.NewKafkaOptions();
            options.PipelinedPublish = pipelined;
            options.LingerMs = linger;
            await KafkaTopics.EnsureAsync(options);
            using var publisher = new KafkaPublisher(options);
            var relay = new OutboxRelay(infra.Db, publisher, NullLogger<OutboxRelay>.Instance);

            await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
            var rows = await SeedBacklogAsync();
            await publisher.PublishAsync(new OutboxMessage(Guid.NewGuid(), Guid.NewGuid(), "Warmup", "{}"), default); // connect first

            var clock = Stopwatch.StartNew();
            var published = 0;
            int n;
            while ((n = await relay.PublishBatchAsync(batchSize, default)) > 0) published += n;
            clock.Stop();

            Assert.Equal(rows, published);
            Assert.Equal(0, await infra.CountAsync("select count(*) from outbox where published_at is null"));
            output.WriteLine($"{(pipelined ? "pipelined " : "sequential")} batch={batchSize,3} linger.ms={linger}: {published} messages in {clock.Elapsed.TotalSeconds,6:F2} s = {published / clock.Elapsed.TotalSeconds,7:F0} msg/s");
        }
    }

    private async Task<int> SeedBacklogAsync()
    {
        await using var conn = await infra.Db.OpenConnectionAsync();
        await using var importer = await conn.BeginBinaryImportAsync("copy outbox (id, stream_id, type, payload, created_at) from stdin (format binary)");
        var start = DateTime.UtcNow.AddMinutes(-10);
        var rows = 0;
        for (var e = 0; e < EventsPerOrder; e++)
        {
            for (var o = 0; o < Orders; o++)
            {
                await importer.StartRowAsync();
                await importer.WriteAsync(Guid.NewGuid(), NpgsqlTypes.NpgsqlDbType.Uuid);
                await importer.WriteAsync(StreamId(o), NpgsqlTypes.NpgsqlDbType.Uuid);
                await importer.WriteAsync("OrderNoted", NpgsqlTypes.NpgsqlDbType.Text);
                await importer.WriteAsync($$"""{"orderId":"{{StreamId(o)}}","note":"event {{e}} of order {{o}}, padded to a realistic size ............................................................"}""", NpgsqlTypes.NpgsqlDbType.Jsonb);
                await importer.WriteAsync(start.AddMilliseconds(rows), NpgsqlTypes.NpgsqlDbType.TimestampTz);
                rows++;
            }
        }
        await importer.CompleteAsync();
        return rows;
    }

    private static readonly Guid[] Streams = Enumerable.Range(0, Orders).Select(_ => Guid.NewGuid()).ToArray();
    private static Guid StreamId(int order) => Streams[order];
}

/// <summary>Pipelining must not cost ordering: every order's events arrive in outbox order on a real broker.</summary>
[Collection(nameof(InfrastructureCollection))]
public class PipelinedRelayOrderingTests(Infrastructure infra)
{
    [Fact]
    public async Task Pipelined_relay_keeps_each_orders_events_in_order()
    {
        var options = infra.NewKafkaOptions();
        options.PipelinedPublish = true;
        await KafkaTopics.EnsureAsync(options);
        using var publisher = new KafkaPublisher(options);
        var relay = new OutboxRelay(infra.Db, publisher, NullLogger<OutboxRelay>.Instance);

        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var streams = Enumerable.Range(0, 30).Select(_ => Guid.NewGuid()).ToArray();
        var expected = streams.ToDictionary(s => s, _ => new List<Guid>());
        var at = DateTime.UtcNow.AddMinutes(-5);
        for (var e = 0; e < 10; e++)
        {
            foreach (var s in streams)
            {
                var id = Guid.NewGuid();
                expected[s].Add(id);
                at = at.AddMilliseconds(1);
                await infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload, created_at) values ($1, $2, 'OrderNoted', '{}'::jsonb, $3)", id, s, at);
            }
        }

        while (await relay.PublishBatchAsync(100, default) > 0) { }

        using var reader = new Confluent.Kafka.ConsumerBuilder<string, string>(new Confluent.Kafka.ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = Guid.NewGuid().ToString(),
            AutoOffsetReset = Confluent.Kafka.AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        reader.Subscribe(options.Topic);
        var received = streams.ToDictionary(s => s, _ => new List<Guid>());
        var deadline = DateTime.UtcNow.AddSeconds(60);
        var total = 0;
        while (total < 300 && DateTime.UtcNow < deadline)
        {
            var r = reader.Consume(TimeSpan.FromMilliseconds(500));
            if (r is null) continue;
            received[Guid.Parse(r.Message.Key)].Add(Guid.Parse(MessageHeaders.Read(r.Message.Headers, MessageHeaders.MessageId)));
            total++;
        }

        foreach (var s in streams) Assert.Equal(expected[s], received[s]);
    }
}
