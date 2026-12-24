using System.Collections.Concurrent;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

public class KafkaRuns(ITestOutputHelper output)
{
    const string OutboxTable = """
create table outbox (
    seq          bigint generated always as identity primary key,  -- the relay's order: the order of the inserts
    id           uuid        not null unique,   -- the message id consumers deduplicate on
    stream_id    uuid        not null,          -- the Kafka key, so one order's events stay in order
    type         text        not null,
    payload      jsonb       not null,
    created_at   timestamptz not null default now(),
    published_at timestamptz null
);
create index outbox_unpublished_seq on outbox (seq) where published_at is null;
""";
    static async Task Exec(NpgsqlDataSource db, string sql) { await using var c = db.CreateCommand(sql); await c.ExecuteNonQueryAsync(); }
    static async Task<long> Scalar(NpgsqlDataSource db, string sql) { await using var c = db.CreateCommand(sql); return Convert.ToInt64(await c.ExecuteScalarAsync()); }

    [Fact]
    public async Task Outbox_end_to_end_with_the_short_answer_consumer()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.6.1").Build();
        await Task.WhenAll(pg.StartAsync(), kafka.StartAsync());
        await using var db = NpgsqlDataSource.Create(pg.GetConnectionString());
        await Exec(db, OutboxTable);
        await Exec(db, "create table events (stream_id uuid, version int, type text, unique (stream_id, version)); create table processed_messages (consumer text, message_id uuid, primary key (consumer, message_id)); create table applied (message_id uuid)");

        var b = Host.CreateApplicationBuilder();
        b.Services.AddSingleton(db); b.Services.AddSingleton(new KafkaPublisher(kafka.GetBootstrapAddress())); b.Services.AddHostedService<Relay>();
        using var host = b.Build(); await host.StartAsync();

        var stream = Guid.NewGuid();
        await new Writer(db).Append(stream, 0, [new("Placed", "{\"n\":1}"), new("Paid", "{\"n\":2}"), new("Shipped", "{\"n\":3}")], default);
        // a second write with the same version must leave nothing behind
        await Assert.ThrowsAsync<PostgresException>(() => new Writer(db).Append(stream, 0, [new("Placed", "{}")], default));
        for (var i = 0; i < 100 && await Scalar(db, "select count(*) from outbox where published_at is null") > 0; i++) await Task.Delay(200);
        Assert.Equal(3, await Scalar(db, "select count(*) from outbox where published_at is not null"));
        await Exec(db, "update outbox set published_at = null where type = 'Paid'");   // as after a crash: published twice
        for (var i = 0; i < 100 && await Scalar(db, "select count(*) from outbox where published_at is null") > 0; i++) await Task.Delay(200);
        await host.StopAsync();

        var claim = new Claim(db); var seen = new ConcurrentQueue<string>(); var failed = false;
        async Task Handle(ConsumeResult<string, string> r, CancellationToken ct)
        {
            if (r.Offset.Value == 1 && !failed) { failed = true; seen.Enqueue("1 failed"); throw new InvalidOperationException("first try"); }
            var m = new OutboxMessage(new Guid(r.Message.Headers.GetLastBytes("id")), Guid.Parse(r.Message.Key), "", r.Message.Value);
            seen.Enqueue($"{r.Offset.Value} {(await claim.Outbox6(m, ct) ? "applied" : "duplicate")} {r.Message.Value}");
        }
        using var stop = new CancellationTokenSource();
        var run = Task.Run(() => new OffsetLoop(NullLogger.Instance, kafka.GetBootstrapAddress(), "g", Handle).Run(stop.Token));
        for (var i = 0; i < 300 && seen.Count < 5; i++) await Task.Delay(200);
        stop.Cancel(); await run;
        output.WriteLine(string.Join("\n", seen));
        Assert.Equal(3, await Scalar(db, "select count(*) from applied"));
        Assert.Equal(5, seen.Count);

        using var admin = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = kafka.GetBootstrapAddress(), GroupId = "g" }).Build();
        var committed = admin.Committed([new TopicPartition("orders", 0)], TimeSpan.FromSeconds(10)).Single().Offset.Value;
        output.WriteLine($"committed after shutdown: {committed}"); Assert.Equal(4, committed);

        // the other two consume loops, on the same topic
        var n = 0; using var s2 = new CancellationTokenSource();
        var simple = Task.Run(() => new SimpleLoop(new() { BootstrapServers = kafka.GetBootstrapAddress(), ConsumerGroup = "g2", Topic = "orders" }, (_, _) => { if (++n == 4) s2.CancelAfter(1000); return Task.CompletedTask; }).Run(s2.Token));
        var end = await Record.ExceptionAsync(() => simple.WaitAsync(TimeSpan.FromSeconds(60)));
        output.WriteLine($"simple loop: {n} messages, ended with {end?.GetType().Name}"); Assert.Equal(4, n);

        using var c3 = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = kafka.GetBootstrapAddress(), GroupId = "g3", AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoOffsetStore = false }).Build();
        c3.Subscribe("orders"); var k = 0; using var s3 = new CancellationTokenSource();
        var poll = Task.Run(() => new PollLoop(NullLogger.Instance, c3, async (_, ct) => { await Task.Delay(1500, ct); if (++k == 4) s3.CancelAfter(2000); }).Run(s3.Token));
        await poll.WaitAsync(TimeSpan.FromSeconds(90)); Assert.Equal(4, k);
        committed = admin2(kafka.GetBootstrapAddress(), "g3"); output.WriteLine($"poll loop: {k} messages, committed {committed}"); Assert.Equal(4, committed);
        static long admin2(string s, string g) { using var a = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = s, GroupId = g }).Build(); return a.Committed([new TopicPartition("orders", 0)], TimeSpan.FromSeconds(10)).Single().Offset.Value; }
    }

    [Fact]
    public async Task PostgreSQL_blocks()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build(); await pg.StartAsync();
        await using var db = NpgsqlDataSource.Create(pg.GetConnectionString());
        await Exec(db, "create table jobs (id bigint generated always as identity primary key, done bool not null default false, locked_until timestamptz); insert into jobs (done) select false from generate_series(1,50); create table results (id bigint); create table orders (id uuid primary key, customer_id text, total numeric); create table processed_messages (consumer text, message_id uuid, primary key (consumer, message_id)); create table applied (message_id uuid)");
        var j = new Jobs(db);
        await Task.WhenAll(j.Worker(), j.Worker(), j.Worker());
        Assert.Equal(0, await Scalar(db, "select count(*) from jobs where not done"));
        await Exec(db, "update jobs set done = false where id = 1");
        await using (var conn = await db.OpenConnectionAsync())
        {
            await using var c = new NpgsqlCommand("update jobs set locked_until = now() + interval '1 minute' where id = 1 returning locked_until", conn);
            var until = (DateTime)(await c.ExecuteScalarAsync())!;
            await j.Finish(conn, 1, until.AddSeconds(-5)); Assert.Equal(0, await Scalar(db, "select count(*) from results"));
            await j.Finish(conn, 1, until); Assert.Equal(1, await Scalar(db, "select count(*) from results"));
        }
        var o = new NewOrder(Guid.NewGuid(), "c", 1); await j.InsertOrder(o, default); await j.InsertOrder(o, default);
        Assert.Equal(1, await Scalar(db, "select count(*) from orders"));
        var m = new OutboxMessage(Guid.NewGuid(), Guid.NewGuid(), "", "");
        Assert.True(await new Claim(db).Idempotent6(m, m.Id, default)); Assert.False(await new Claim(db).Idempotent6(m, m.Id, default));
    }
}
