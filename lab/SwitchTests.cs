using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Messaging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

// Switching an outbox from the polling relay to Debezium. What does a consumer that skips known events see?
public class SwitchTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Keys = 100;
    readonly Guid[] _ids = Enumerable.Range(0, Keys).Select(_ => Guid.NewGuid()).ToArray();
    readonly INetwork _net = new NetworkBuilder().Build();
    KafkaContainer _kafka = null!; PostgreSqlContainer _pg = null!; IContainer _connect = null!;
    NpgsqlDataSource _db = null!;
    int _written; // events per order so far

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithNetwork(_net).WithListener("kafka:19092").Build();
        _pg = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(_net).WithNetworkAliases("pg").WithCommand("-c", "wal_level=logical").Build();
        await Task.WhenAll(_kafka.StartAsync(), _pg.StartAsync());
        _connect = new ContainerBuilder("quay.io/debezium/connect:3.8.0.Final").WithNetwork(_net).WithPortBinding(8083, true)
            .WithEnvironment("BOOTSTRAP_SERVERS", "kafka:19092").WithEnvironment("GROUP_ID", "connect")
            .WithEnvironment("CONFIG_STORAGE_TOPIC", "c_config").WithEnvironment("OFFSET_STORAGE_TOPIC", "c_offsets").WithEnvironment("STATUS_STORAGE_TOPIC", "c_status")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8083).ForPath("/connectors")))
            .Build();
        await _connect.StartAsync();
        _db = NpgsqlDataSource.Create(_pg.GetConnectionString());
        await Sql("""
            create table outbox (id uuid primary key, stream_id uuid not null, type text not null, payload jsonb not null,
                created_at timestamptz not null default now(), published_at timestamptz null,
                seq bigint generated always as identity, parked_at timestamptz null, park_reason text null);
            create index on outbox (seq) where published_at is null;
            """);
        await KafkaTopics.EnsureAsync(Options);
    }

    public async Task DisposeAsync()
    {
        await _db.DisposeAsync();
        await _connect.DisposeAsync(); await _kafka.DisposeAsync(); await _pg.DisposeAsync(); await _net.DisposeAsync();
    }

    KafkaOptions Options => new() { BootstrapServers = _kafka.GetBootstrapAddress() }; // topic orders, 3 partitions
    async Task Sql(string sql) { await using var c = _db.CreateCommand(sql); await c.ExecuteNonQueryAsync(); }
    async Task<long> Count(string sql) { await using var c = _db.CreateCommand(sql); return Convert.ToInt64(await c.ExecuteScalarAsync()); }

    // n more events for every order, one transaction per round
    async Task Write(int rounds)
    {
        for (var r = 0; r < rounds; r++)
        {
            var n = ++_written;
            await using var c = _db.CreateCommand("insert into outbox (id, stream_id, type, payload) select gen_random_uuid(), k, 'OrderEvent', jsonb_build_object('key', k, 'n', $2::int) from unnest($1) k");
            c.Parameters.Add(new() { Value = _ids }); c.Parameters.Add(new() { Value = n });
            await c.ExecuteNonQueryAsync();
        }
    }

    async Task Slot() { await Sql("create publication dbz_publication for table outbox"); await Sql("select pg_create_logical_replication_slot('debezium', 'pgoutput')"); }

    async Task StartDebezium()
    {
        using var http = new HttpClient();
        var config = new Dictionary<string, string>
        {
            ["connector.class"] = "io.debezium.connector.postgresql.PostgresConnector",
            ["database.hostname"] = "pg", ["database.port"] = "5432", ["database.user"] = "postgres", ["database.password"] = "postgres", ["database.dbname"] = "postgres",
            ["topic.prefix"] = "db", ["plugin.name"] = "pgoutput", ["slot.name"] = "debezium",
            ["publication.name"] = "dbz_publication", ["publication.autocreate.mode"] = "disabled",
            ["table.include.list"] = "public.outbox", ["snapshot.mode"] = "no_data",
            ["key.converter"] = "org.apache.kafka.connect.storage.StringConverter", ["value.converter"] = "org.apache.kafka.connect.storage.StringConverter",
            ["transforms"] = "outbox", ["transforms.outbox.type"] = "io.debezium.transforms.outbox.EventRouter",
            ["transforms.outbox.table.field.event.key"] = "stream_id", ["transforms.outbox.route.by.field"] = "type",
            ["transforms.outbox.route.topic.regex"] = "(.*)", ["transforms.outbox.route.topic.replacement"] = "orders",
        };
        var url = $"http://{_connect.Hostname}:{_connect.GetMappedPublicPort(8083)}/connectors";
        var r = await http.PostAsJsonAsync(url, new { name = "outbox", config });
        Assert.True(r.IsSuccessStatusCode, await r.Content.ReadAsStringAsync());
        for (var i = 0; await Count("select count(*) from pg_replication_slots where active") == 0; i++)
        {
            if (i >= 240) Assert.Fail("Debezium did not take the slot: " + await http.GetStringAsync(url + "/outbox/status"));
            await Task.Delay(250);
        }
    }

    sealed class Slow(IMessagePublisher inner) : IMessagePublisher // a relay that needs about 5 ms more per message, as with the default linger.ms
    {
        public async Task PublishAsync(OutboxMessage m, CancellationToken ct) { await Task.Delay(5, ct); await inner.PublishAsync(m, ct); }
    }

    sealed class Seen
    {
        public readonly ConcurrentDictionary<string, int> Highest = new();
        public readonly ConcurrentDictionary<string, byte> Handled = new();
        public readonly ConcurrentDictionary<string, byte> OutOfOrder = new();
        public readonly ConcurrentDictionary<(string Key, bool Debezium), int> Partition = new();
        public readonly ConcurrentDictionary<int, long> Next = new();
        public int Duplicates, FromDebezium, FromRelay;
    }

    // Skips events it handled before (as with a processed-messages table); notes every event handled before an earlier one of its order.
    Task Consume(Seen s, CancellationToken ct) => Task.Run(() =>
    {
        using var c = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = Options.BootstrapServers, GroupId = "g", AutoOffsetReset = AutoOffsetReset.Earliest }).Build();
        c.Subscribe("orders");
        try
        {
            while (true)
            {
                var r = c.Consume(ct);
                var e = JsonDocument.Parse(r.Message.Value).RootElement;
                var key = e.GetProperty("key").GetString()!; var n = e.GetProperty("n").GetInt32();
                Assert.Equal(key, r.Message.Key);
                var debezium = !r.Message.Headers.TryGetLastBytes(MessageHeaders.MessageId, out _);
                s.Partition[(key, debezium)] = r.Partition.Value;
                if (debezium) s.FromDebezium++; else s.FromRelay++;
                if (!s.Handled.TryAdd($"{key}/{n}", 0)) s.Duplicates++;
                else
                {
                    if (n != s.Highest.GetValueOrDefault(key) + 1) s.OutOfOrder[key] = 0;
                    s.Highest[key] = Math.Max(n, s.Highest.GetValueOrDefault(key));
                }
                s.Next[r.Partition.Value] = r.Offset.Value + 1;
            }
        }
        catch (OperationCanceledException) { }
        finally { c.Close(); }
    });

    async Task Until(Func<Task<bool>> done, string what)
    {
        for (var i = 0; !await done(); i++) { Assert.True(i < 1200, "Timed out: " + what); await Task.Delay(200); }
    }

    Task Drained(Seen s) => Until(() =>
    {
        using var c = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = Options.BootstrapServers, GroupId = "w" }).Build();
        return Task.FromResult(Enumerable.Range(0, 3).All(p =>
        {
            var high = c.QueryWatermarkOffsets(new TopicPartition("orders", p), TimeSpan.FromSeconds(10)).High.Value;
            return high == 0 || s.Next.GetValueOrDefault(p) >= high;
        }));
    }, "drained");

    Task RelayedUpTo(long seq) => Until(async () => await Count($"select count(*) from outbox where published_at is null and seq <= {seq}") == 0, "relay");
    Task AllHandled(Seen s) => Until(() => Task.FromResult(s.Handled.Count == Keys * _written), "all handled");

    [Theory]
    [InlineData("a0")] [InlineData("a1")] [InlineData("a2")] [InlineData("a3")] [InlineData("a4")]
    public async Task Switch(string arm)
    {
        var seen = new Seen(); using var stop = new CancellationTokenSource(); using var kafka = new KafkaPublisher(Options);
        var slow = arm is "a0" or "a1" or "a3" or "a4";
        var relay = new OutboxRelay(_db, slow ? new Slow(kafka) : kafka, NullLogger<OutboxRelay>.Instance, new OutboxRelayOptions { ListenForNotifications = false });
        var consumer = arm == "a2" ? Task.CompletedTask : Consume(seen, stop.Token);

        await Write(40);                                      // 4,000 rows from before the slot
        var older = await Count("select max(seq) from outbox");
        if (arm != "a0") await Slot();
        await relay.StartAsync(default);

        switch (arm)
        {
            case "a0": // control: only the relay
                await Write(5); await RelayedUpTo(long.MaxValue); await Write(5);
                break;
            case "a1": // the page as it is: both run while the relay still has rows from before the slot
                await StartDebezium();
                output.WriteLine($"a1: rows older than the slot still unpublished when Debezium was up: {await Count($"select count(*) from outbox where published_at is null and seq <= {older}")}");
                await Write(5);
                await RelayedUpTo(older);
                await relay.StopAsync(default);
                await Write(5);
                break;
            case "a2": // rows from before the slot are all published, but the consumer has not read them yet
                await RelayedUpTo(older);
                await relay.StopAsync(default);
                await StartDebezium();
                await Write(5);
                await Task.Delay(5000);
                consumer = Consume(seen, stop.Token);
                break;
            case "a3": // the proposed steps
                await Write(5);
                await RelayedUpTo(older);
                await relay.StopAsync(default);
                await Write(5);                              // waits in the outbox and in the WAL
                await Drained(seen);
                await StartDebezium();
                await Write(5);
                break;
            case "a4": // the older rows are published and handled; then both run together
                await RelayedUpTo(older);
                await Drained(seen);
                await StartDebezium();
                for (var i = 0; i < 10; i++) { await Write(1); await Task.Delay(100); }
                await RelayedUpTo(long.MaxValue);
                await relay.StopAsync(default);
                await Write(5);
                break;
        }
        string lost = "0";
        try { await AllHandled(seen); } catch (Exception) { lost = (Keys * _written - seen.Handled.Count).ToString(); }
        await Task.Delay(3000);
        if (arm != "a2" && arm != "a0") { } else if (arm == "a0") await relay.StopAsync(default);
        stop.Cancel(); await consumer;

        var both = _ids.Select(k => k.ToString()).Where(k => seen.Partition.ContainsKey((k, true)) && seen.Partition.ContainsKey((k, false))).ToList();
        var moved = both.Where(k => seen.Partition[(k, true)] != seen.Partition[(k, false)]).ToHashSet();
        output.WriteLine($"RESULT {arm}: orders out of order {seen.OutOfOrder.Count} of {Keys} (moved to another partition: {moved.Count}; out of order among moved {seen.OutOfOrder.Keys.Count(moved.Contains)}, among not moved {seen.OutOfOrder.Keys.Count(k => !moved.Contains(k))}); lost {lost}; duplicates skipped {seen.Duplicates}; from relay {seen.FromRelay}, from Debezium {seen.FromDebezium}");
    }
}
