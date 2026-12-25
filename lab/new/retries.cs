#:sdk Microsoft.NET.Sdk.Web
#:package Npgsql@10.0.3
#:package Confluent.Kafka@2.16.0
#:property PublishAot=false

using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddSimpleConsole(o => o.SingleLine = true).AddFilter("Microsoft", LogLevel.Warning);
// 5 seconds per query, so that a frozen database becomes an error. The keepalives free a lock when its machine vanishes.
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create("Host=localhost;Username=postgres;Password=postgres;Timeout=5;Command Timeout=5;" +
    "Options=-c tcp_keepalives_idle=10 -c tcp_keepalives_interval=5 -c tcp_keepalives_count=4 -c tcp_user_timeout=30000"));
builder.Services.AddSingleton<Inbox>();
builder.Services.AddHostedService<OrderConsumer>();
var app = builder.Build();

// Created at start-up to keep this sample in one file. In your service, use a migration.
await using (var create = app.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand("""
    create table if not exists orders (id text primary key, amount numeric not null);

    create table if not exists processed_messages (message_id text primary key);

    create table if not exists dead_letters (
        seq         bigint generated always as identity primary key,  -- the order in which they were parked
        message_id  text        not null unique,                      -- the same message is parked only once
        key         text        not null,                             -- the Kafka key: here, the order id
        payload     bytea       not null,                             -- the exact bytes, also when they are not text
        headers     text        not null,
        topic       text        not null,
        partition   int         not null,
        "offset"    bigint      not null,
        failed      boolean     not null,                             -- false: it only waits behind one that failed
        error       text        not null,
        parked_at   timestamptz not null default now(),
        resolved_at timestamptz null,                                 -- null: still open
        resolution  text        null                                  -- 'replayed' or 'skipped'
    );
    create index if not exists dead_letters_open on dead_letters using hash (key) where resolved_at is null;
    create index if not exists dead_letters_failed on dead_letters (parked_at) where failed and resolved_at is null;
    """)) await create.ExecuteNonQueryAsync();

app.MapGet("/dead-letters", (Inbox inbox, CancellationToken ct) => inbox.OpenAsync(ct));
app.MapPost("/dead-letters/replay", (string? key, Inbox inbox, CancellationToken ct) => inbox.ReplayAsync(key, ct));
app.MapPost("/dead-letters/skip", (string id, Inbox inbox, CancellationToken ct) => inbox.SkipAsync(id, ct));

// Only for playing: sends one message. amount=oops makes broken JSON, asText=true sends the number as text.
var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = "localhost:9092", LingerMs = 0 }).Build();
app.MapPost("/demo/{order}/{type}", async (string order, string type, string amount, bool? asText) =>
{
    var value = $$"""{"type":"{{type}}","orderId":"{{order}}","amount":{{(asText == true ? $"\"{amount}\"" : amount)}}}""";
    var headers = new Headers { { "message-id", Encoding.UTF8.GetBytes(Guid.CreateVersion7().ToString()) } };
    await producer.ProduceAsync("orders", new Message<string, string> { Key = order, Value = value, Headers = headers });
    return value;
});

app.Run();

static class Handler   // your code goes here
{
    static readonly JsonSerializerOptions Json = new() { PropertyNameCaseInsensitive = true };
    // Without JsonRequired, a missing amount would silently become 0.
    record OrderEvent([property: JsonRequired] string Type, [property: JsonRequired] string OrderId, [property: JsonRequired] decimal Amount);

    public static async Task HandleAsync(Incoming message, NpgsqlConnection conn, CancellationToken ct)
    {
        var e = JsonSerializer.Deserialize<OrderEvent>(message.Payload, Json) ?? throw new JsonException("the payload is null");
        if (e.OrderId is null) throw new JsonException("the orderId is null");   // JsonRequired lets a null through
        var sql = e.Type switch
        {
            "placed" => "insert into orders (id, amount) values ($1, $2)",
            "changed" => "update orders set amount = $2 where id = $1",
            _ => throw new NotSupportedException($"unknown type '{e.Type}'"),
        };
        if (await conn.Sql(sql, e.OrderId, e.Amount).ExecuteNonQueryAsync(ct) == 0)
            throw new InvalidOperationException($"order {e.OrderId} does not exist");
    }
}

static class Failure
{
    // How often to try a message that fails while the database is up.
    public static int TriesFor(Exception error) => error switch
    {
        JsonException or FormatException or NotSupportedException => 1,                  // it will never work
        PostgresException { SqlState: ['2', '2', ..] or "23502" or "23514" } => 1,       // the data itself is wrong
        PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } => 10,          // statement_timeout on the server
        NpgsqlException { IsTransient: true } or TimeoutException => 10,                 // deadlock, dropped connection, timeout
        HttpRequestException { StatusCode: null } => 10,                                 // no answer at all
        HttpRequestException { StatusCode: { } status } => (int)status is 408 or 429 or 502 or 503 or 504 ? 10 : 1,
        { InnerException: { } inner } => TriesFor(inner),                                // EF Core and HttpClient wrap errors
        _ => 3,                                                                          // unknown: probably a bug, maybe a race
    };

    // 0.2 s, 0.4 s, 0.8 s ... up to 30 s, minus a random part of up to a half.
    public static TimeSpan Wait(int failures) =>
        TimeSpan.FromSeconds(Math.Min(0.2 * Math.Pow(2, Math.Min(failures, 20) - 1), 30) * (1 - Random.Shared.NextDouble() / 2));
}

class OrderConsumer(Inbox inbox, ILogger<OrderConsumer> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // On .NET 8 or 9, start with "await Task.Yield();": Consume blocks, and the app would never finish starting.
        await CreateTopicAsync();
        using var consumer = new ConsumerBuilder<string?, byte[]?>(new ConsumerConfig   // raw bytes: Consume itself cannot fail on a bad payload
        {
            BootstrapServers = "localhost:9092",
            GroupId = "order-service",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,                       // commit only when a message is applied or parked
        }).Build();
        try
        {
            consumer.Subscribe("orders");
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string?, byte[]?> result;
                try { result = consumer.Consume(ct); }
                catch (ConsumeException ex) when (!ex.Error.IsFatal)
                {
                    log.LogWarning("Kafka: {Error}", ex.Error.Reason);
                    await Task.Delay(1_000, ct);
                    continue;
                }
                if (!await FinishAsync(consumer, result, ct)) continue;
                try { consumer.Commit(result); }
                catch (KafkaException ex) when (!ex.Error.IsFatal)
                {
                    log.LogWarning("Commit failed: {Error}", ex.Error.Reason);   // the message can come again, and is then skipped
                }
            }
        }
        finally { consumer.Close(); }                       // leave the group now, so that another instance takes over at once
    }

    // True when the message is applied or parked. False when the partition has moved to another instance.
    async Task<bool> FinishAsync(IConsumer<string?, byte[]?> consumer, ConsumeResult<string?, byte[]?> result, CancellationToken ct)
    {
        var message = Incoming.From(result);
        for (int failures = 1, tries = 1; ; failures++)
        {
            try
            {
                log.LogInformation("{What} {Order}, offset {Offset}", await inbox.ReceiveAsync(message, ct), message.Key, message.Offset);
                return true;
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                var wait = Failure.Wait(failures);
                if (!await inbox.DatabaseAnswersAsync(ct))
                    log.LogWarning("Database down, offset {Offset} waits {Wait:0.0} s", message.Offset, wait.TotalSeconds);
                else if (tries++ >= Failure.TriesFor(ex) && await inbox.TryParkAsync(message, ex.Message, ct))
                    return true;
                else
                    log.LogWarning("Offset {Offset} failed: {Error} Next try in {Wait:0.0} s", message.Offset, ex.Message, wait.TotalSeconds);

                if (!KeepPolling(consumer, result.TopicPartition, wait, ct)) return false;
            }
        }
    }

    // Waits, but keeps calling Consume. Otherwise Kafka gives the partition away after max.poll.interval.ms, 5 minutes.
    static bool KeepPolling(IConsumer<string?, byte[]?> consumer, TopicPartition partition, TimeSpan wait, CancellationToken ct)
    {
        for (var end = DateTime.UtcNow + wait; DateTime.UtcNow < end;)
        {
            ct.ThrowIfCancellationRequested();
            consumer.Pause(consumer.Assignment);            // again each time: a partition may have been added
            try
            {
                if (consumer.Consume(TimeSpan.FromMilliseconds(100)) is { } early) consumer.Seek(early.TopicPartitionOffset);   // read it again later
            }
            catch (ConsumeException ex) when (!ex.Error.IsFatal) { Thread.Sleep(100); }
        }
        consumer.Resume(consumer.Assignment);
        return consumer.Assignment.Contains(partition);
    }

    static async Task CreateTopicAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = "localhost:9092" }).Build();
        try { await admin.CreateTopicsAsync([new TopicSpecification { Name = "orders", NumPartitions = 1, ReplicationFactor = 1 }]); }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists)) { }
    }
}

class Inbox(NpgsqlDataSource db, ILogger<Inbox> log)
{
    const int MaxParked = 20;   // still open, from the last 10 minutes. More is not a bad message, but a bug or a bad deployment.

    public async Task<string> ReceiveAsync(Incoming m, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await LockKeyAsync(conn, m.Key, ct);
        // A skipped message stays skipped, also if you empty processed_messages to build your tables again.
        if (await conn.Sql("""
            select 1 from processed_messages where message_id = $1
            union all select 1 from dead_letters where message_id = $1 and resolution = 'skipped'
            """, m.Id).ExecuteScalarAsync(ct) is not null)
            return "Skipped a duplicate for";

        var behind = await conn.Sql("select 1 from dead_letters where key = $1 and resolved_at is null limit 1", m.Key).ExecuteScalarAsync(ct) is not null;
        if (behind)
            await InsertDeadLetterAsync(conn, m, failed: false, "waits for an earlier message of this key", ct);
        else
        {
            await Handler.HandleAsync(m, conn, ct);
            await conn.Sql("insert into processed_messages values ($1)", m.Id).ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);                          // the change and the message id, both or none
        return behind ? "Parked behind an open dead letter:" : "Applied";
    }

    // False: not parked, so the caller has to wait and try again.
    public async Task<bool> TryParkAsync(Incoming m, string error, CancellationToken ct)
    {
        try
        {
            await using var conn = await db.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);
            await LockKeyAsync(conn, m.Key, ct);
            if (await conn.Sql("select 1 from processed_messages where message_id = $1", m.Id).ExecuteScalarAsync(ct) is not null)
                return true;                               // another instance has applied it in the meantime
            if (await conn.Sql("select count(*) from dead_letters where failed and resolved_at is null and parked_at > now() - interval '10 minutes'").ExecuteScalarAsync(ct) is >= (long)MaxParked)
            {
                log.LogCritical("{Max} messages parked within 10 minutes. Parking has stopped: look for a bug or a bad deployment", MaxParked);
                return false;
            }
            await InsertDeadLetterAsync(conn, m, failed: true, error, ct);
            await tx.CommitAsync(ct);
            log.LogError("Parked {Order}, offset {Offset}: {Error}", m.Key, m.Offset, error);
            return true;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            log.LogError("Could not park offset {Offset}: {Error}", m.Offset, ex.Message);
            return false;
        }
    }

    public async Task<bool> DatabaseAnswersAsync(CancellationToken ct)
    {
        try { await using var ping = db.CreateCommand("select 1"); await ping.ExecuteScalarAsync(ct); return true; }
        catch (Exception) when (!ct.IsCancellationRequested) { return false; }
    }

    // One key, or all keys. Each key in order, and it stops at the first message that still fails.
    public async Task<object> ReplayAsync(string? key, CancellationToken ct)
    {
        var keys = new List<string>();
        await using (var select = db.CreateCommand("select key from dead_letters where resolved_at is null and ($1::text is null or key = $1) group by key order by min(seq)"))
        {
            select.Parameters.Add(new NpgsqlParameter { Value = (object?)key ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
            await using var row = await select.ExecuteReaderAsync(ct);
            while (await row.ReadAsync(ct)) keys.Add(row.GetString(0));
        }
        var replayed = 0;
        var stillFailing = new Dictionary<string, string>();
        foreach (var k in keys)
        {
            try { while (await ReplayNextAsync(k, ct)) replayed++; }
            catch (Exception ex) when (!ct.IsCancellationRequested) { stillFailing[k] = ex.Message; }
        }
        return new { replayed, stillFailing };
    }

    async Task<bool> ReplayNextAsync(string key, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await LockKeyAsync(conn, key, ct);                 // the consumer cannot park or apply for this key meanwhile
        Incoming m;
        await using (var row = await conn.Sql("""
            select message_id, key, payload, headers, topic, partition, "offset" from dead_letters
            where key = $1 and resolved_at is null   -- in the order of Kafka, also if an older message was parked later
            order by min(seq) over (partition by topic, partition), "offset" limit 1
            """, key).ExecuteReaderAsync(ct))
        {
            if (!await row.ReadAsync(ct)) return false;    // nothing open any more
            m = new Incoming(row.GetString(0), row.GetString(1), row.GetFieldValue<byte[]>(2), row.GetString(3), row.GetString(4), row.GetInt32(5), row.GetInt64(6));
        }
        await Handler.HandleAsync(m, conn, ct);
        await ResolveAsync(conn, m.Id, "replayed", ct);
        await tx.CommitAsync(ct);                          // the change and the mark, both or none: safe to stop or run twice
        return true;
    }

    public async Task<string> SkipAsync(string id, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (await conn.Sql("select key from dead_letters where message_id = $1", id).ExecuteScalarAsync(ct) is not string key) return "not found";
        await LockKeyAsync(conn, key, ct);
        var done = await ResolveAsync(conn, id, "skipped", ct);
        await tx.CommitAsync(ct);
        return done ? "skipped" : "already resolved";
    }

    static async Task<bool> ResolveAsync(NpgsqlConnection conn, string id, string how, CancellationToken ct) =>
        await conn.Sql("""
            with done as (update dead_letters set resolved_at = now(), resolution = $2 where message_id = $1 and resolved_at is null returning message_id)
            insert into processed_messages select message_id from done
            """, id, how).ExecuteNonQueryAsync(ct) == 1;

    static async Task InsertDeadLetterAsync(NpgsqlConnection conn, Incoming m, bool failed, string error, CancellationToken ct)
    {
        // Replayed before, and now it fails again: it gets a new row, so that you see it again. A skipped message stays closed.
        await conn.Sql("delete from dead_letters where message_id = $1 and resolution = 'replayed'", m.Id).ExecuteNonQueryAsync(ct);
        await conn.Sql("""
            insert into dead_letters (message_id, key, payload, headers, topic, partition, "offset", failed, error)
            values ($1, $2, $3, $4, $5, $6, $7, $8, $9) on conflict (message_id) do nothing
            """, m.Id, m.Key, m.Payload, m.Headers, m.Topic, m.Partition, m.Offset, failed, Incoming.Clean(error)).ExecuteNonQueryAsync(ct);
    }

    // One transaction at a time per key, until it commits. The consumer and a replay use the same lock.
    static Task LockKeyAsync(NpgsqlConnection conn, string key, CancellationToken ct) =>
        conn.Sql("select pg_advisory_xact_lock(hashtextextended($1, 0))", key).ExecuteNonQueryAsync(ct);

    public async Task<object> OpenAsync(CancellationToken ct)
    {
        await using var select = db.CreateCommand("""
            select message_id, key, failed, error, left(encode(payload, 'escape'), 200), parked_at
            from dead_letters where resolved_at is null order by seq limit 100
            """);
        await using var row = await select.ExecuteReaderAsync(ct);
        var open = new List<object>();
        while (await row.ReadAsync(ct))
            open.Add(new { id = row.GetString(0), key = row.GetString(1), failed = row.GetBoolean(2), error = row.GetString(3), payload = row.GetString(4), parkedAt = row.GetDateTime(5) });
        return open;
    }
}

record Incoming(string Id, string Key, byte[] Payload, string Headers, string Topic, int Partition, long Offset)
{
    public static Incoming From(ConsumeResult<string?, byte[]?> r)
    {
        var place = $"{r.Topic}/{r.Partition.Value}/{r.Offset.Value}";
        var id = r.Message.Headers.TryGetLastBytes("message-id", out var bytes) && bytes is { Length: > 0 and <= 200 } ? Text(bytes) : place;
        var headers = string.Join('\n', r.Message.Headers.Select(h => $"{h.Key}: {Text(h.GetValueBytes() ?? [])}"));
        return new Incoming(id, Clean(r.Message.Key ?? place), r.Message.Value ?? [], Clean(headers), r.Topic, r.Partition.Value, r.Offset.Value);
    }

    static string Text(byte[] bytes) => Clean(Encoding.UTF8.GetString(bytes));
    public static string Clean(string text) => text.Replace('\0', '\uFFFD');   // PostgreSQL refuses a NUL character in text
}

static class SqlExtensions
{
    public static NpgsqlCommand Sql(this NpgsqlConnection conn, string sql, params object[] values)
    {
        var command = new NpgsqlCommand(sql, conn);
        foreach (var value in values) command.Parameters.Add(new NpgsqlParameter { Value = value });
        return command;
    }
}
