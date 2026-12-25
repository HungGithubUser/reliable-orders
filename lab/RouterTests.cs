using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace KafkaGaps;

public sealed class Stack : IAsyncLifetime
{
    readonly INetwork _net = new NetworkBuilder().Build();
    public KafkaContainer Kafka = null!; public PostgreSqlContainer Pg = null!; public IContainer Connect = null!;

    public async Task InitializeAsync()
    {
        Kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithNetwork(_net).WithListener("kafka:19092").Build();
        Pg = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(_net).WithNetworkAliases("pg").WithCommand("-c", "wal_level=logical").Build();
        await Task.WhenAll(Kafka.StartAsync(), Pg.StartAsync());
        Connect = new ContainerBuilder("quay.io/debezium/connect:3.8.0.Final").WithNetwork(_net).WithPortBinding(8083, true)
            .WithEnvironment("BOOTSTRAP_SERVERS", "kafka:19092").WithEnvironment("GROUP_ID", "connect")
            .WithEnvironment("CONFIG_STORAGE_TOPIC", "c_config").WithEnvironment("OFFSET_STORAGE_TOPIC", "c_offsets").WithEnvironment("STATUS_STORAGE_TOPIC", "c_status")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8083).ForPath("/connectors")))
            .Build();
        await Connect.StartAsync();
    }
    public async Task DisposeAsync() { await Connect.DisposeAsync(); await Kafka.DisposeAsync(); await Pg.DisposeAsync(); await _net.DisposeAsync(); }
}

// Debezium's outbox event router in front of the consumer of the outbox sample. Can the consumer read the messages?
public class RouterTests(Stack stack, ITestOutputHelper output) : IClassFixture<Stack>
{
    const string Text = "org.apache.kafka.connect.storage.StringConverter";
    static Dictionary<string, string> Extra(string arm) => arm switch
    {
        "none" => [],                                                                              // the control
        "headers-only" => new() { ["transforms.outbox.table.fields.additional.placement"] = "id:header:message-id,type:header:type" },
        "key-only" => new() { ["key.converter"] = Text },
        "both" => new() { ["transforms.outbox.table.fields.additional.placement"] = "id:header:message-id,type:header:type", ["key.converter"] = Text },
        "both-json" => new()                                                                       // both, and a payload as real JSON
        {
            ["transforms.outbox.table.fields.additional.placement"] = "id:header:message-id,type:header:type", ["key.converter"] = Text,
            ["transforms.outbox.table.expand.json.payload"] = "true", ["value.converter"] = "org.apache.kafka.connect.json.JsonConverter", ["value.converter.schemas.enable"] = "false",
        },
        _ => throw new ArgumentException(arm),
    };

    public static IEnumerable<object[]> Cases() => from a in new[] { "none", "headers-only", "key-only", "both", "both-json" } from run in new[] { 1, 2, 3 } select new object[] { a, run };

    [Theory, MemberData(nameof(Cases))]
    public async Task Read(string arm, int run)
    {
        var name = $"{arm.Replace('-', '_')}_{run}"; var topic = "orders-" + name; var boot = stack.Kafka.GetBootstrapAddress();
        var url = $"http://{stack.Connect.Hostname}:{stack.Connect.GetMappedPublicPort(8083)}/connectors"; using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(30) };
        await using (var root = NpgsqlDataSource.Create(stack.Pg.GetConnectionString())) { await using var c = root.CreateCommand($"create database {name}"); await c.ExecuteNonQueryAsync(); }
        await using var db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(stack.Pg.GetConnectionString()) { Database = name }.ConnectionString);
        async Task Sql(string sql) { await using var c = db.CreateCommand(sql); await c.ExecuteNonQueryAsync(); }
        async Task<string> One(string sql) { await using var c = db.CreateCommand(sql); return Convert.ToString(await c.ExecuteScalarAsync()) ?? ""; }
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = boot }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 3, ReplicationFactor = 1 }]);
        // the tables of the sample
        await Sql("""
            create table outbox (
                seq bigint generated always as identity primary key, id uuid not null unique, order_id uuid not null, type text not null,
                payload jsonb not null, created_at timestamptz not null default now(), published_at timestamptz null);
            create table processed_messages (consumer text not null, message_id uuid not null, primary key (consumer, message_id));
            create table order_status (order_id uuid primary key, status text not null, messages int not null);
            """);
        var config = new Dictionary<string, string>
        {
            ["connector.class"] = "io.debezium.connector.postgresql.PostgresConnector", ["plugin.name"] = "pgoutput", ["slot.name"] = name,
            ["database.hostname"] = "pg", ["database.port"] = "5432", ["database.user"] = "postgres", ["database.password"] = "postgres", ["database.dbname"] = name,
            ["topic.prefix"] = name, ["publication.autocreate.mode"] = "filtered", ["table.include.list"] = "public.outbox", ["snapshot.mode"] = "no_data",
            ["transforms"] = "outbox", ["transforms.outbox.type"] = "io.debezium.transforms.outbox.EventRouter",
            ["transforms.outbox.table.field.event.key"] = "order_id", ["transforms.outbox.route.by.field"] = "type",
            ["transforms.outbox.route.topic.regex"] = "(.*)", ["transforms.outbox.route.topic.replacement"] = topic,
        };
        foreach (var (k, v) in Extra(arm)) config[k] = v;
        OrderStatusConsumer? consumer = null; var log = new Log();
        try
        {
            var post = await http.PostAsJsonAsync(url, new { name, config });
            Assert.True(post.IsSuccessStatusCode, await post.Content.ReadAsStringAsync());
            var active = false;
            for (var i = 0; i < 240 && !active; i++) { active = await One($"select count(*) from pg_replication_slots where slot_name = '{name}' and active") == "1"; if (!active) await Task.Delay(500); }
            Assert.True(active, await http.GetStringAsync($"{url}/{name}/status"));

            Guid o1 = Guid.CreateVersion7(), o2 = Guid.CreateVersion7();
            foreach (var (order, type) in new[] { (o1, "OrderPlaced"), (o2, "OrderPlaced"), (o1, "OrderPaid") })
                await Sql($$"""insert into outbox (id, order_id, type, payload) values ('{{Guid.CreateVersion7()}}', '{{order}}', '{{type}}', '{"Id": "{{order}}", "Amount": 12.5}')""");

            var raw = Raw(boot, topic, 3);
            foreach (var m in raw)
                output.WriteLine($"ROUTER-RAW {arm} run {run}: key {m.Message.Key} | headers {string.Join(", ", m.Message.Headers.Select(h => $"{h.Key}={(h.GetValueBytes() is { } b ? Encoding.UTF8.GetString(b) : "null")}"))} | value {m.Message.Value}");
            Assert.Equal(3, raw.Count);

            consumer = new OrderStatusConsumer(db, log, boot, topic); await consumer.StartAsync(default);
            for (var i = 0; i < 60 && await One("select count(*) from processed_messages") != "3"; i++) await Task.Delay(250);
            var applied = await One("select count(*) from processed_messages");
            var idsMatch = await One("select count(*) from outbox o join processed_messages p on p.message_id = o.id");
            var statusOk = await One($"select count(*) from order_status where (order_id = '{o1}' and status = 'OrderPaid' and messages = 2) or (order_id = '{o2}' and status = 'OrderPlaced' and messages = 1)");
            output.WriteLine($"ROUTER {arm} run {run}: applied {applied} of 3, ids that match the outbox {idsMatch}, orders with the right status {statusOk} of 2 | warnings: {string.Join(" ## ", log.Lines.Where(l => l.StartsWith("Warning")).GroupBy(l => l).Select(g => $"{g.Count()}x {g.Key}"))}");
            var works = arm.StartsWith("both");
            Assert.Equal(works ? ("3", "3", "2") : ("0", "0", "0"), (applied, idsMatch, statusOk));
        }
        finally
        {
            if (consumer != null) { using var limit = new CancellationTokenSource(10_000); await consumer.StopAsync(limit.Token); }
            await http.DeleteAsync($"{url}/{name}");
            for (var i = 0; i < 60 && await One($"select count(*) from pg_replication_slots where slot_name = '{name}' and active") != "0"; i++) await Task.Delay(500);
            await Sql($"select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = '{name}'");
        }
    }

    static List<ConsumeResult<string, string>> Raw(string boot, string topic, int n)
    {
        using var c = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = boot, GroupId = Guid.NewGuid().ToString(), EnableAutoCommit = false }).Build();
        c.Assign(Enumerable.Range(0, 3).Select(p => new TopicPartitionOffset(topic, p, 0)));
        var got = new List<ConsumeResult<string, string>>(); var until = DateTime.UtcNow.AddSeconds(40);
        while (got.Count < n && DateTime.UtcNow < until) if (c.Consume(TimeSpan.FromSeconds(1)) is { } r) got.Add(r);
        return got;
    }

    sealed class Log : ILogger<OrderStatusConsumer>
    {
        public readonly ConcurrentQueue<string> Lines = new();
        public IDisposable? BeginScope<T>(T state) where T : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        void ILogger.Log<T>(LogLevel level, EventId id, T state, Exception? e, Func<T, Exception?, string> f) => Lines.Enqueue($"{level}: {f(state, e)}");
    }
}

// The consumer of the outbox sample, unchanged except for the address and the topic, which are parameters here.
public class OrderStatusConsumer(NpgsqlDataSource db, ILogger<OrderStatusConsumer> log, string bootstrap, string topic) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // On .NET 8 or 9, start with "await Task.Yield();": Consume blocks, and the app would never finish starting.
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "order-status",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,                    // commit only after the work is saved
        }).Build();
        try
        {
            consumer.Subscribe(topic);
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? message = null;
                try
                {
                    message = consumer.Consume(ct);
                    await ApplyOnceAsync(message.Message, ct);
                    consumer.Commit(message);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    log.LogWarning("Consumer: {Error}. Trying again", ex.Message);
                    if (message is not null && consumer.Assignment.Contains(message.TopicPartition))
                        consumer.Seek(message.TopicPartitionOffset);   // read the same message again, never skip it
                    await Task.Delay(1_000, ct);
                }
            }
        }
        finally { consumer.Close(); }   // leave the group now, so that another instance takes over at once
    }

    async Task ApplyOnceAsync(Message<string, string> message, CancellationToken ct)
    {
        var id = Guid.Parse(Encoding.UTF8.GetString(message.Headers.GetLastBytes("message-id")));
        var type = Encoding.UTF8.GetString(message.Headers.GetLastBytes("type"));

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        await using var claim = new NpgsqlCommand(
            "insert into processed_messages (consumer, message_id) values ('order-status', $1) on conflict do nothing", conn, tx);
        claim.Parameters.Add(new NpgsqlParameter { Value = id });
        if (await claim.ExecuteNonQueryAsync(ct) == 0)
        {
            log.LogInformation("Skipped a duplicate: {Type} {Id}", type, id);
            return;
        }

        await using var apply = new NpgsqlCommand("""
            insert into order_status (order_id, status, messages) values ($1, $2, 1)
            on conflict (order_id) do update set status = excluded.status, messages = order_status.messages + 1
            """, conn, tx);
        apply.Parameters.Add(new NpgsqlParameter { Value = Guid.Parse(message.Key) });
        apply.Parameters.Add(new NpgsqlParameter { Value = type });
        await apply.ExecuteNonQueryAsync(ct);
        await tx.CommitAsync(ct);                        // the claim and the work: both or none
        log.LogInformation("Applied {Type} {Id}", type, id);
    }
}
