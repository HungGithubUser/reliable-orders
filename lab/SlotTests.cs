using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

public sealed class Stack : IAsyncLifetime
{
    readonly INetwork _net = new NetworkBuilder().Build();
    public KafkaContainer Kafka = null!; public PostgreSqlContainer Stock = null!, WithDecoderbufs = null!; public IContainer Connect = null!;

    public async Task InitializeAsync()
    {
        Kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").WithNetwork(_net).WithListener("kafka:19092").Build();
        Stock = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(_net).WithNetworkAliases("stock").WithCommand("-c", "wal_level=logical").Build();
        WithDecoderbufs = new PostgreSqlBuilder("quay.io/debezium/postgres:17").WithNetwork(_net).WithNetworkAliases("decoderbufs").WithCommand("-c", "wal_level=logical").Build();
        await Task.WhenAll(Kafka.StartAsync(), Stock.StartAsync(), WithDecoderbufs.StartAsync());
        Connect = new ContainerBuilder("quay.io/debezium/connect:3.8.0.Final").WithNetwork(_net).WithPortBinding(8083, true)
            .WithEnvironment("BOOTSTRAP_SERVERS", "kafka:19092").WithEnvironment("GROUP_ID", "connect")
            .WithEnvironment("CONFIG_STORAGE_TOPIC", "c_config").WithEnvironment("OFFSET_STORAGE_TOPIC", "c_offsets").WithEnvironment("STATUS_STORAGE_TOPIC", "c_status")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8083).ForPath("/connectors")))
            .Build();
        await Connect.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await Connect.DisposeAsync(); await Kafka.DisposeAsync(); await Stock.DisposeAsync(); await WithDecoderbufs.DisposeAsync(); await _net.DisposeAsync();
    }
}

// The outbox moves from a polling relay to Debezium with a slot made by hand. Which events reach the topic?
public class SlotTests(Stack stack, ITestOutputHelper output) : IClassFixture<Stack>
{
    // arm, server, slot made by hand (name, plugin), plugin.name in the connector ("" = not set). slot.name is always "debezium", the default.
    static readonly (string Arm, string Server, string Slot, string SlotPlugin, string Plugin)[] Arms =
    [
        ("right-name", "stock", "debezium", "pgoutput", "pgoutput"),
        ("other-name", "stock", "outbox_slot", "pgoutput", "pgoutput"),
        ("plugin-not-set-stock", "stock", "debezium", "pgoutput", ""),
        ("plugin-not-set", "decoderbufs", "debezium", "pgoutput", ""),
        ("slot-decoderbufs", "decoderbufs", "debezium", "decoderbufs", "pgoutput"),
        ("other-name-plugin-not-set", "decoderbufs", "outbox_slot", "pgoutput", ""),
    ];

    public static IEnumerable<object[]> Cases() => from a in Arms from run in Enumerable.Range(1, a.Arm.Contains("plugin") || a.Arm.Contains("decoderbufs") ? 3 : 5) select new object[] { a.Arm, run };

    NpgsqlDataSource _db = null!;
    string _name = "", _url = "";
    readonly HttpClient _http = new();

    async Task Sql(string sql) { await using var c = _db.CreateCommand(sql); await c.ExecuteNonQueryAsync(); }
    async Task<string> One(string sql) { await using var c = _db.CreateCommand(sql); return Convert.ToString(await c.ExecuteScalarAsync()) ?? ""; }
    Task Write(string phase, int n) => Sql($"insert into outbox (id, stream_id, type, payload) select gen_random_uuid(), gen_random_uuid(), 'OrderEvent', jsonb_build_object('phase', '{phase}', 'n', n) from generate_series(1, {n}) n");
    Task<string> Slots() => One("select coalesce(string_agg(slot_name || '/' || plugin || (case when active then ' active' else ' not active' end) || ' at ' || confirmed_flush_lsn, ', ' order by slot_name), 'none') from pg_replication_slots");

    // the polling relay, one pass until nothing waits
    async Task<int> Relay()
    {
        using var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = stack.Kafka.GetBootstrapAddress() }).Build();
        var rows = new List<(Guid Id, string Payload)>();
        await using (var c = _db.CreateCommand("select id, payload::text from outbox where published_at is null order by seq"))
        await using (var r = await c.ExecuteReaderAsync())
            while (await r.ReadAsync()) rows.Add((r.GetGuid(0), r.GetString(1)));
        await Task.WhenAll(rows.Select(x => p.ProduceAsync(_name, new() { Key = x.Id.ToString(), Value = x.Payload, Headers = new Headers { { "relay", [1] } } })));
        await using var mark = _db.CreateCommand("update outbox set published_at = now() where id = any($1)");
        mark.Parameters.Add(new() { Value = rows.Select(x => x.Id).ToArray() });
        return await mark.ExecuteNonQueryAsync();
    }

    // distinct events in the topic, per phase and sender
    Dictionary<string, int> Topic()
    {
        using var c = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = stack.Kafka.GetBootstrapAddress(), GroupId = Guid.NewGuid().ToString(), EnableAutoCommit = false }).Build();
        var tp = new TopicPartition(_name, 0);
        var high = c.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10)).High.Value;
        c.Assign(new TopicPartitionOffset(tp, 0));
        var seen = new HashSet<string>();
        while (high > 0)
        {
            var r = c.Consume(TimeSpan.FromSeconds(20)) ?? throw new Exception("topic read timed out");
            var e = JsonDocument.Parse(r.Message.Value).RootElement;
            seen.Add($"{e.GetProperty("phase").GetString()}|{(r.Message.Headers.TryGetLastBytes("relay", out _) ? "relay" : "debezium")}|{e.GetProperty("n").GetInt32()}");
            if (r.Offset.Value + 1 >= high) break;
        }
        return seen.GroupBy(s => s[..s.LastIndexOf('|')]).ToDictionary(g => g.Key, g => g.Count());
    }

    Dictionary<string, string> Config(string server, string plugin)
    {
        var c = new Dictionary<string, string>
        {
            ["connector.class"] = "io.debezium.connector.postgresql.PostgresConnector",
            ["database.hostname"] = server, ["database.port"] = "5432", ["database.user"] = "postgres", ["database.password"] = "postgres", ["database.dbname"] = _name,
            ["topic.prefix"] = _name, ["publication.name"] = "dbz_publication", ["publication.autocreate.mode"] = "disabled",
            ["table.include.list"] = "public.outbox", ["snapshot.mode"] = "no_data",
            ["key.converter"] = "org.apache.kafka.connect.storage.StringConverter", ["value.converter"] = "org.apache.kafka.connect.storage.StringConverter",
            ["transforms"] = "outbox", ["transforms.outbox.type"] = "io.debezium.transforms.outbox.EventRouter",
            ["transforms.outbox.table.field.event.key"] = "stream_id", ["transforms.outbox.route.by.field"] = "type",
            ["transforms.outbox.route.topic.regex"] = "(.*)", ["transforms.outbox.route.topic.replacement"] = _name,
        }; // slot.name is not set: the default is "debezium"
        if (plugin != "") c["plugin.name"] = plugin;
        return c;
    }

    // "active" when Debezium reads from a slot, else what it says
    async Task<string> Started()
    {
        var status = "";
        for (var i = 0; i < 480; i++)
        {
            if (await One("select count(*) from pg_replication_slots where active") != "0") return "active";
            var r = await _http.GetAsync($"{_url}/{_name}/status");
            if (r.IsSuccessStatusCode)
            {
                var s = await r.Content.ReadFromJsonAsync<JsonElement>();
                status = s.ToString();
                var t = s.GetProperty("tasks").EnumerateArray().FirstOrDefault();
                if (t.ValueKind == JsonValueKind.Object && t.GetProperty("state").GetString() == "FAILED")
                    return "task FAILED: " + string.Join(" / ", t.GetProperty("trace").GetString()!.Split('\n').Where(l => l.Contains("Exception")).Select(l => l.Trim()).Distinct().Take(4));
            }
            await Task.Delay(250);
        }
        return "not active after 120 s: " + status;
    }

    async Task<Dictionary<string, int>> WaitFor(string phase, int n)
    {
        var seen = Topic();
        for (var i = 0; i < 60 && seen.GetValueOrDefault(phase + "|debezium") < n; i++) { await Task.Delay(1000); seen = Topic(); }
        await Task.Delay(5000);
        return Topic();
    }

    static string Show(Dictionary<string, int> d) => string.Join(", ", d.OrderBy(x => x.Key).Select(x => $"{x.Key.Replace("|", " by ")} {x.Value}"));

    [Theory, MemberData(nameof(Cases))]
    public async Task Switch(string arm, int run)
    {
        var (_, server, slot, slotPlugin, plugin) = Arms.Single(a => a.Arm == arm);
        var pg = server == "stock" ? stack.Stock : stack.WithDecoderbufs;
        _name = $"{arm.Replace('-', '_')}_{run}";
        _url = $"http://{stack.Connect.Hostname}:{stack.Connect.GetMappedPublicPort(8083)}/connectors";
        await using (var admin = NpgsqlDataSource.Create(pg.GetConnectionString())) { await using var c = admin.CreateCommand($"create database {_name}"); await c.ExecuteNonQueryAsync(); }
        _db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.GetConnectionString()) { Database = _name }.ConnectionString);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = stack.Kafka.GetBootstrapAddress() }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = _name, NumPartitions = 1, ReplicationFactor = 1 }]);
        try
        {
            await Sql("""
                create table outbox (id uuid primary key, stream_id uuid not null, type text not null, payload jsonb not null,
                    published_at timestamptz null, seq bigint generated always as identity);
                create publication dbz_publication for table outbox;
                """);
            await Write("old", 100);
            await Sql($"select pg_create_logical_replication_slot('{slot}', '{slotPlugin}')");
            var relayed = await Relay();                       // every row older than the slot is out; the relay stops for good
            await Write("gap", 200);                           // committed after the relay stopped, before Debezium starts
            var gapEnd = await One("select pg_current_wal_lsn()");
            var before = await Slots();
            Assert.Equal("200", await One("select count(*) from outbox where published_at is null"));
            await Task.Delay(1000);
            var since = DateTime.UtcNow;

            var post = await _http.PostAsJsonAsync(_url, new { name = _name, config = Config(server, plugin) });
            var start = post.IsSuccessStatusCode ? await Started() : $"refused by Connect: {(int)post.StatusCode} {await post.Content.ReadAsStringAsync()}";
            var slots = await Slots();
            output.WriteLine($"PG arm={arm} run={run} | server {await One("show server_version")} | relay sent {relayed}, stopped; then 200 gap events up to {gapEnd} | slots before: {before} | start: {start} | slots after: {slots}");

            if (start == "active")
            {
                await Write("after", 100);
                var seen = await WaitFor("after", 100);
                var (o, _) = await stack.Connect.GetLogsAsync(since);
                var bad = o.Split('\n').Where(l => l.Contains("WARN") || l.Contains("ERROR")).ToList();
                output.WriteLine($"PG-RESULT arm={arm} run={run} | gap events sent {seen.GetValueOrDefault("gap|debezium")} of 200, never sent {200 - seen.GetValueOrDefault("gap|debezium")} | topic: {Show(seen)} | connector: {await _http.GetStringAsync($"{_url}/{_name}/status")}");
                output.WriteLine($"PG-LOG arm={arm} run={run} | ERROR lines {bad.Count(l => l.Contains("ERROR"))}, WARN lines {bad.Count(l => l.Contains("WARN"))}: " + string.Join(" ## ", bad.Select(l => l.Length > 220 ? l[..220] : l).Take(12)));
                (await _http.PostAsync($"{_url}/{_name}/restart?includeTasks=true", null)).EnsureSuccessStatusCode();
                await Task.Delay(3000);
                Assert.Equal("active", await Started());
                await Write("later", 50);
                seen = await WaitFor("later", 50);
                output.WriteLine($"PG-RESTART arm={arm} run={run} | after a restart of the connector: gap events never sent {200 - seen.GetValueOrDefault("gap|debezium")}; later {seen.GetValueOrDefault("later|debezium")} of 50; still unpublished in the table: {await One("select count(*) from outbox where published_at is null and payload->>'phase' = 'gap'")}; slots: {await Slots()}");
            }
            else
            {
                output.WriteLine($"PG-RESULT arm={arm} run={run} | nothing sent by Debezium | topic: {Show(Topic())}");
                // correct plugin.name and see whether the gap events are still there
                (await _http.PutAsJsonAsync($"{_url}/{_name}/config", Config(server, slotPlugin))).EnsureSuccessStatusCode();
                await Task.Delay(3000);
                await _http.PostAsync($"{_url}/{_name}/restart?includeTasks=true", null);
                var again = await Started();
                await Write("after", 100);
                var seen = await WaitFor("after", 100);
                output.WriteLine($"PG-FIXED arm={arm} run={run} | plugin.name corrected to {slotPlugin}: {again} | gap events sent {seen.GetValueOrDefault("gap|debezium")} of 200 | topic: {Show(seen)}");
            }
        }
        finally
        {
            await _http.DeleteAsync($"{_url}/{_name}");
            for (var i = 0; i < 120 && await One("select count(*) from pg_replication_slots where active") != "0"; i++) await Task.Delay(500);
            foreach (var s in (await One("select coalesce(string_agg(slot_name, ','), '') from pg_replication_slots")).Split(',', StringSplitOptions.RemoveEmptyEntries))
                await Sql($"select pg_drop_replication_slot('{s}')"); // a slot can only be dropped from its own database
            await _db.DisposeAsync();
        }
    }
}
