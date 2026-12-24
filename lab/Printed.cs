using System.Net;
using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using Polly;
using Polly.Retry;

public record OutboxMessage(Guid Id, Guid StreamId, string Type, string Payload);
public record OrderEvent(string Type, string Json);
public record NewOrder(Guid Id, string Customer, decimal Total);
public interface IProjector { Task<bool> HandleAsync(Guid messageId, string type, string payload, CancellationToken ct); }

// the reader's own helpers, named as in the posts
static class Sql
{
    public static async Task<int> Execute(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, params object[] args)
    {
        await using var c = new NpgsqlCommand(sql, conn, tx);
        foreach (var a in args) c.Parameters.Add(new NpgsqlParameter { Value = a });
        return await c.ExecuteNonQueryAsync();
    }
}

class Writer(NpgsqlDataSource db)
{
    static Task InsertEvent(NpgsqlConnection c, NpgsqlTransaction t, Guid s, int v, OrderEvent e, CancellationToken ct) =>
        Sql.Execute(c, t, "insert into events (stream_id, version, type) values ($1, $2, $3)", s, v, e.Type);
    static Task InsertOutbox(NpgsqlConnection c, NpgsqlTransaction t, Guid id, Guid s, OrderEvent e, CancellationToken ct) =>
        Sql.Execute(c, t, "insert into outbox (id, stream_id, type, payload) values ($1, $2, $3, $4::jsonb)", id, s, e.Type, e.Json);

    public async Task Append(Guid streamId, int version, OrderEvent[] events, CancellationToken ct)
    {
// >>> printed: outbox-pattern 3
await using var conn = await db.OpenConnectionAsync(ct);
await using var tx = await conn.BeginTransactionAsync(ct);

foreach (var e in events)
{
    version++;
    await InsertEvent(conn, tx, streamId, version, e, ct);   // unique (stream_id, version)
    await InsertOutbox(conn, tx, Guid.CreateVersion7(), streamId, e, ct);
}

await tx.CommitAsync(ct);
// <<<
    }
}

public class KafkaPublisher(string servers) : IDisposable
{
    readonly IProducer<string, string> _p = new ProducerBuilder<string, string>(Config(servers)).Build();
    static ProducerConfig Config(string servers)
    {
        var c =
// >>> printed: outbox-pattern 5
new ProducerConfig
{
    Acks = Acks.All,            // wait for all in-sync replicas
    EnableIdempotence = true,   // broker drops the producer's own retries
    MessageTimeoutMs = 30_000,  // default is 5 minutes; the relay's transaction stays open while a publish hangs
    LingerMs = 0,               // this relay awaits every message: don't wait 5 ms to fill a batch
}
// <<<
        ;
        c.BootstrapServers = servers;
        return c;
    }
    public Task PublishAsync(OutboxMessage m, CancellationToken ct) => _p.ProduceAsync("orders",
        new Message<string, string> { Key = m.StreamId.ToString(), Value = m.Payload, Headers = new Headers { { "id", m.Id.ToByteArray() } } }, ct);
    public void Dispose() => _p.Dispose();
}

class Relay(NpgsqlDataSource db, KafkaPublisher publisher, ILogger<Relay> log) : BackgroundService
{
    static async Task<bool> TryLock(NpgsqlConnection c, NpgsqlTransaction t, string sql)
    { await using var k = new NpgsqlCommand(sql, c, t); return (bool)(await k.ExecuteScalarAsync())!; }
    static async Task<List<OutboxMessage>> Query(NpgsqlConnection c, NpgsqlTransaction t, string sql, int n)
    {
        await using var k = new NpgsqlCommand(sql, c, t) { Parameters = { new() { Value = n } } };
        await using var r = await k.ExecuteReaderAsync(); var l = new List<OutboxMessage>();
        while (await r.ReadAsync()) l.Add(new(r.GetGuid(0), r.GetGuid(1), r.GetString(2), r.GetString(3)));
        return l;
    }
    static Task MarkPublished(NpgsqlConnection c, NpgsqlTransaction t, IEnumerable<Guid> ids) =>
        Sql.Execute(c, t, "update outbox set published_at = now() where id = any($1)", ids.ToArray());

// >>> printed: outbox-pattern 4
async Task<int> PublishBatchAsync(int batchSize, CancellationToken ct)
{
    await using var conn = await db.OpenConnectionAsync(ct);
    await using var tx = await conn.BeginTransactionAsync(ct);

    // Every replica runs a relay. Only the one that gets this lock publishes; it is released when the transaction ends.
    if (!await TryLock(conn, tx, "select pg_try_advisory_xact_lock(42)")) return 0;

    var batch = await Query(conn, tx, """
        select id, stream_id, type, payload::text
        from outbox
        where published_at is null
        order by seq
        limit $1
        for update skip locked
        """, batchSize);
    if (batch.Count == 0) return 0;

    foreach (var message in batch)
        await publisher.PublishAsync(message, ct);   // throws at the first failure: nothing is marked

    await MarkPublished(conn, tx, batch.Select(m => m.Id));
    await tx.CommitAsync(ct);
    return batch.Count;
}

protected override async Task ExecuteAsync(CancellationToken ct)
{
    var delay = TimeSpan.FromMilliseconds(200);
    while (!ct.IsCancellationRequested)
    {
        try
        {
            var published = await PublishBatchAsync(100, ct);
            delay = TimeSpan.FromMilliseconds(200);
            if (published > 0) continue;             // drain the backlog first
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            log.LogWarning(ex, "Outbox relay failed, retrying in {Delay}", delay);
            await Task.Delay(delay, ct);
            delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 10_000));
            continue;
        }
        await Task.Delay(200, ct);                   // nothing to do: poll again
    }
}
// <<<
}

class Claim(NpgsqlDataSource db)
{
    const string ConsumerName = "shipping";
    static Task ApplyToReadModel(NpgsqlConnection c, NpgsqlTransaction t, OutboxMessage m) =>
        Sql.Execute(c, t, "insert into applied (message_id) values ($1)", m.Id);
    static Task<int> Execute(NpgsqlConnection c, NpgsqlTransaction t, string sql, params object[] a) => Sql.Execute(c, t, sql, a);

    public async Task<bool> Outbox6(OutboxMessage message, CancellationToken ct)
    {
        const string consumerName = "shipping";
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
// >>> printed: outbox-pattern 6
var claimed = await Execute(conn, tx, """
    insert into processed_messages (consumer, message_id) values ($1, $2)
    on conflict do nothing
    """, consumerName, message.Id);

if (claimed == 0) return false;      // seen before: do nothing

await ApplyToReadModel(conn, tx, message);
await tx.CommitAsync(ct);
return true;
// <<<
    }
    public async Task<bool> Idempotent6(OutboxMessage message, Guid messageId, CancellationToken ct)
    {
// >>> printed: idempotent 6
await using var conn = await db.OpenConnectionAsync(ct);
await using var tx = await conn.BeginTransactionAsync(ct);

await using (var claim = new NpgsqlCommand(
    "insert into processed_messages (consumer, message_id) values ($1, $2) on conflict do nothing", conn, tx))
{
    claim.Parameters.Add(new NpgsqlParameter { Value = ConsumerName });
    claim.Parameters.Add(new NpgsqlParameter { Value = messageId });
    if (await claim.ExecuteNonQueryAsync(ct) == 0)
    {
        return false; // already processed; the transaction rolls back on dispose
    }
}

await ApplyToReadModel(conn, tx, message);
await tx.CommitAsync(ct);
return true;
// <<<
    }
}

class OffsetLoop(ILogger log, string servers, string group, Func<ConsumeResult<string, string>, CancellationToken, Task> HandleAsync)
{
    public async Task Run(CancellationToken ct)
    {
// >>> printed: kafka-consumer-offset 1
var config = new ConsumerConfig
{
    // ...
    EnableAutoCommit = true,        // commit in the background, every AutoCommitIntervalMs (default 5000)
    EnableAutoOffsetStore = false,  // ...but only offsets you stored yourself
};
// <<<
        config.BootstrapServers = servers; config.GroupId = group; config.AutoOffsetReset = AutoOffsetReset.Earliest;   // the "// ..."
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe("orders");
// >>> printed: kafka-consumer-offset 1
try
{
    while (!ct.IsCancellationRequested)
    {
        ConsumeResult<string, string>? result = null;
        try
        {
            result = consumer.Consume(ct);     // inside the try: it throws after a long outage, then rejoins the group
            await HandleAsync(result, ct);     // your processing, e.g. a database transaction
            consumer.StoreOffset(result);      // done: will be committed with the next background commit
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is not KafkaException { Error.IsFatal: true })
        {
            log.LogError(ex, "Failed at {Position}", result?.TopicPartitionOffset);
            try { if (result is not null) consumer.Seek(result.TopicPartitionOffset); }  // read it again, never step over it
            catch (KafkaException) { }         // the partition was taken away: its next owner reads the message again
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
        }
    }
}
catch (OperationCanceledException) when (ct.IsCancellationRequested)
{
    // shutdown: Consume(ct) throws when the token is cancelled
}
finally
{
    consumer.Close();                       // commits what was stored, then leaves the group
}
// <<<
    }
}

class PollLoop(ILogger log, IConsumer<string, string> consumer, Func<ConsumeResult<string, string>, CancellationToken, Task> HandleAsync)
{
    public void Run(CancellationToken ct)
    {
// >>> printed: kafka-max 3
// config: EnableAutoCommit = true, EnableAutoOffsetStore = false
try
{
    while (!ct.IsCancellationRequested)
    {
        var result = consumer.Consume(ct);
        var handler = Task.Run(() => HandleAsync(result, ct));
        if (Task.WaitAny([handler], TimeSpan.FromSeconds(1)) < 0)   // fast messages never pause
            PollUntilDone(consumer, handler);

        // A rebalance while polling can move the partition: its new owner reads the message again.
        var owned = consumer.Assignment.Contains(result.TopicPartition);
        try
        {
            handler.GetAwaiter().GetResult();                       // rethrows a handler failure
            if (owned) consumer.StoreOffset(result);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            log.LogError(ex, "Failed at {Position}", result.TopicPartitionOffset);
            if (owned) consumer.Seek(result.TopicPartitionOffset);  // read it again, never step over it
            ct.WaitHandle.WaitOne(TimeSpan.FromSeconds(5));
        }
    }
}
catch (OperationCanceledException) when (ct.IsCancellationRequested) { }   // shutdown
finally { consumer.Close(); }                       // commits what was stored, then leaves the group

static void PollUntilDone(IConsumer<string, string> consumer, Task handler)
{
    var paused = new HashSet<TopicPartition>();
    while (!handler.IsCompleted)
    {
        var active = consumer.Assignment.Except(paused).ToList();   // ALL owned partitions, also newly assigned ones
        if (active.Count > 0) { consumer.Pause(active); paused.UnionWith(active); }

        var early = consumer.Consume(TimeSpan.FromMilliseconds(200));   // counts as a poll
        if (early is null) continue;
        consumer.Pause([early.TopicPartition]);                     // assigned during this very call
        paused.Add(early.TopicPartition);
        consumer.Seek(early.TopicPartitionOffset);                  // read it again after Resume
    }
    consumer.Resume(paused);
}
// <<<
    }
}

class ConsumerOptions { public string BootstrapServers = "", ConsumerGroup = "", Topic = ""; }
class SimpleLoop(ConsumerOptions options, Func<Message<string, string>, CancellationToken, Task> HandleWithRetryAsync)
{
    public async Task Run(CancellationToken ct)
    {
// >>> printed: idempotent 10
using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
{
    BootstrapServers = options.BootstrapServers,
    GroupId = options.ConsumerGroup,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
}).Build();

consumer.Subscribe(options.Topic);
try
{
    while (!ct.IsCancellationRequested)
    {
        var result = consumer.Consume(ct);
        await HandleWithRetryAsync(result.Message, ct);   // if this throws, the loop ends uncommitted and the message comes again
        consumer.Commit(result);
    }
}
finally
{
    consumer.Close();   // leave the group now; without it the partitions wait for the session timeout
}
// <<<
    }
}

class RetryLoops(ILogger log, IProjector projector)
{
    const int MaxAttempts = 5;
    Task<bool> HasOpenDeadLettersAsync(string key, CancellationToken ct) => Task.FromResult(false);
    Task<bool> ParkBehindOpenAsync(Guid id, string key, string type, string v, CancellationToken ct) => Task.FromResult(false);
    Task InsertDeadLetter(Guid id, string key, string type, string v, string error, CancellationToken ct) => Task.CompletedTask;
    Task InsertDeadLetter(Guid id, string type, string v, string error, CancellationToken ct) => Task.CompletedTask;

    async Task Idempotent11(Guid messageId, string type, Message<string, string> message, CancellationToken ct)
    {
// >>> printed: idempotent 11
var attempts = 0;
var outageRetries = 0;
while (true)
{
    try
    {
        // An earlier message of this entity is parked: park this one behind it, or it is applied out of order.
        if (message.Key is { } key && await HasOpenDeadLettersAsync(key, ct))
        {
            // Inserts only while an earlier message is still open, and locks that row, so a replay cannot finish in between.
            if (await ParkBehindOpenAsync(messageId, key, type, message.Value, ct)) return;
            if (await HasOpenDeadLettersAsync(key, ct)) return;   // an earlier delivery parked it already
            // Otherwise a replay has just resolved the last open message: handle this one.
        }

        var applied = await projector.HandleAsync(messageId, type, message.Value, ct);
        if (!applied) log.LogInformation("Skipped duplicate message {MessageId}", messageId);
        return;
    }
    catch (Exception ex) when (IsTransient(ex) && !ct.IsCancellationRequested)
    {
        // The database or network is down: wait for as long as the outage lasts. Consumer lag is the alert.
        outageRetries++;
        var delay = TimeSpan.FromMilliseconds(Math.Min(200 * Math.Pow(2, Math.Min(outageRetries, 8)), 30_000));
        log.LogWarning(ex, "Dependency unavailable while handling {MessageId}, retrying in {Delay}", messageId, delay);
        await Task.Delay(delay, ct);
    }
    catch (Exception ex) when (!ct.IsCancellationRequested)
    {
        if (++attempts < MaxAttempts)
        {
            log.LogWarning(ex, "Attempt {Attempt} failed for {MessageId}", attempts, messageId);
            await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempts)), ct);
            continue;
        }

        log.LogError(ex, "Dead-lettering {MessageId} after {Attempts} attempts", messageId, attempts);
        await InsertDeadLetter(messageId, message.Key, type, message.Value, ex.Message, ct);
        return;
    }
}

// Failures of the infrastructure, not of the message: connection refused or reset, timeouts, failover.
static bool IsTransient(Exception ex) => ex switch
{
    NpgsqlException { IsTransient: true } => true,
    PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } => true,   // statement_timeout on the server: Npgsql does not call it transient
    TimeoutException => true,
    // An API you call is down or limits you. An SDK may throw its own exception type: add that too.
    HttpRequestException { StatusCode: null or HttpStatusCode.TooManyRequests or HttpStatusCode.BadGateway
        or HttpStatusCode.ServiceUnavailable or HttpStatusCode.GatewayTimeout } => true,
    _ => ex.InnerException is { } inner && IsTransient(inner),
};
// <<<
    }
    async Task Retries6(Guid messageId, string type, Message<string, string> message, CancellationToken ct)
    {
// >>> printed: retries 6
int attempts = 0, outageRetries = 0;
while (true)
{
    try
    {
        var applied = await projector.HandleAsync(messageId, type, message.Value, ct);
        if (!applied) log.LogInformation("Skipped duplicate message {MessageId}", messageId);
        return;
    }
    catch (Exception ex) when (IsTransient(ex) && !ct.IsCancellationRequested)
    {
        // An outage is not the message's fault: wait for it to end, never dead-letter.
        outageRetries++;
        var delay = TimeSpan.FromMilliseconds(Math.Min(200 * Math.Pow(2, Math.Min(outageRetries, 8)), 30_000));
        log.LogWarning(ex, "Dependency unavailable, retrying in {Delay}", delay);
        await Task.Delay(delay, ct);
    }
    catch (Exception ex) when (!ct.IsCancellationRequested)
    {
        if (++attempts < MaxAttempts)
        {
            log.LogWarning(ex, "Attempt {Attempt} failed for {MessageId}", attempts, messageId);
            await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempts)), ct);
            continue;
        }
        // A poison message must not block the partition forever: park it and move on.
        log.LogError(ex, "Dead-lettering {MessageId} after {Attempts} attempts", messageId, attempts);
        await InsertDeadLetter(messageId, type, message.Value, ex.Message, ct);
        return;
    }
}
// <<<
    }
// >>> printed: retries 1
static bool IsTransient(Exception? ex) => ex switch
{
    TimeoutException => true,
    NpgsqlException { IsTransient: true } => true,
    PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } => true,   // statement_timeout on the server: Npgsql does not call it transient
    HttpRequestException { StatusCode: null } => true,             // connection-level failure
    HttpRequestException { StatusCode: { } status } => (int)status is 408 or 429 or 502 or 503 or 504,
    KafkaException k => k.Error.Code is ErrorCode.Local_Transport or ErrorCode.Local_TimedOut
        or ErrorCode.Local_MsgTimedOut   // ProduceAsync gave up on the broker; the message may still arrive
        or ErrorCode.Local_AllBrokersDown or ErrorCode.LeaderNotAvailable
        or ErrorCode.NotLeaderForPartition or ErrorCode.RequestTimedOut,
    _ => ex?.InnerException is { } inner && IsTransient(inner),   // wrapped errors; anything unknown is permanent
};
// <<<
}

class Jobs(NpgsqlDataSource db)
{
    static readonly TimeSpan Work = TimeSpan.FromMilliseconds(5);
    static Task SaveResult(NpgsqlConnection c, NpgsqlTransaction t, long id) => Sql.Execute(c, t, "insert into results (id) values ($1)", id);
    public async Task Worker()
    {
// >>> printed: postgresql-job 7
while (true)
{
    await using var conn = await db.OpenConnectionAsync();
    await using var tx = await conn.BeginTransactionAsync();

    await using var pick = new NpgsqlCommand(
        "select id from jobs where not done order by id limit 1 for update skip locked", conn, tx);
    var id = await pick.ExecuteScalarAsync();
    if (id is null) return;          // the test stops here; a real worker waits and asks again

    await Task.Delay(Work);          // the job itself, inside the transaction

    await using var mark = new NpgsqlCommand("update jobs set done = true where id = @id", conn, tx);
    mark.Parameters.AddWithValue("id", id);
    await mark.ExecuteNonQueryAsync();
    await tx.CommitAsync();
}
// <<<
    }
    public async Task Finish(NpgsqlConnection conn, long jobId, DateTime lockedUntil)
    {
// >>> printed: postgresql-job 9
// lockedUntil is the value the claim returned
await using var tx = await conn.BeginTransactionAsync();
await SaveResult(conn, tx, jobId);          // the job's own changes

await using var finish = new NpgsqlCommand(
    "update jobs set done = true where id = $1 and locked_until = $2", conn, tx)
{
    Parameters = { new() { Value = jobId }, new() { Value = lockedUntil } }
};
if (await finish.ExecuteNonQueryAsync() == 0)
{
    await tx.RollbackAsync();               // another worker has the job: save nothing
    return;                                 // in a loop, use continue
}
await tx.CommitAsync();
// <<<
    }
    public async Task InsertOrder(NewOrder order, CancellationToken ct)
    {
// >>> printed: npgsql-transient 3
var retry = new ResiliencePipelineBuilder()
    .AddRetry(new RetryStrategyOptions
    {
        ShouldHandle = new PredicateBuilder().Handle<NpgsqlException>(e => e.IsTransient),
        MaxRetryAttempts = 5,                // waits 2 to 5 s in total; 8 retries wait 18 to 36 s. Must outlast a failover
        Delay = TimeSpan.FromMilliseconds(200),
        BackoffType = DelayBackoffType.Exponential,
        UseJitter = true,
    })
    .Build();

await retry.ExecuteAsync(async token =>
{
    await using var conn = await db.OpenConnectionAsync(token);   // db is the NpgsqlDataSource
    await using var tx = await conn.BeginTransactionAsync(token);
    await using var insert = new NpgsqlCommand(
        "insert into orders (id, customer_id, total) values (@id, @customer, @total) on conflict (id) do nothing", conn, tx);
    insert.Parameters.AddWithValue("id", order.Id);
    insert.Parameters.AddWithValue("customer", order.Customer);
    insert.Parameters.AddWithValue("total", order.Total);
    if (await insert.ExecuteNonQueryAsync(token) == 0)
        return;                          // an earlier attempt or delivery already committed
    // the other writes of this unit, such as the outbox message
    await tx.CommitAsync(token);
}, ct);
// <<<
    }
}
