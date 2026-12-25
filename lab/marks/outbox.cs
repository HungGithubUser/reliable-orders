#:sdk Microsoft.NET.Sdk.Web
#:package Npgsql.EntityFrameworkCore.PostgreSQL@10.0.3
#:package Confluent.Kafka@2.16.0
#:property PublishAot=false

using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddFilter("Microsoft.EntityFrameworkCore", LogLevel.Warning).AddFilter("Microsoft.AspNetCore", LogLevel.Warning);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create("Host=localhost;Username=postgres;Password=postgres"));
builder.Services.AddDbContext<ShopDb>((services, options) => options.UseNpgsql(services.GetRequiredService<NpgsqlDataSource>()));
builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddHostedService<OrderStatusConsumer>();   // in real life: another service, with its own database
var app = builder.Build();

// Created at start-up to keep this sample in one file. In your service, use a migration.
await using (var create = app.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand("""
    create table if not exists orders (
        id      uuid    primary key,
        amount  numeric not null,
        status  text    not null
    );
    create table if not exists outbox (
        seq          bigint generated always as identity primary key,  -- the order in which the relay sends
        id           uuid        not null unique,                      -- the message id: consumers skip an id they have seen
        order_id     uuid        not null,                             -- the Kafka key: keeps one order's messages in order
        type         text        not null,
        payload      jsonb       not null,
        created_at   timestamptz not null default now(),
        published_at timestamptz null
    );
    create index if not exists outbox_unpublished on outbox (seq) where published_at is null;

    -- the consumer's tables
    create table if not exists processed_messages (
        consumer   text not null,
        message_id uuid not null,
        primary key (consumer, message_id)
    );
    create table if not exists order_status (
        order_id uuid primary key,
        status   text not null,
        messages int  not null                                         -- how many messages were applied
    );
    """)) await create.ExecuteNonQueryAsync();

app.MapPost("/orders", async (decimal amount, ShopDb db) =>
{
    var order = new Order { Id = Guid.CreateVersion7(), Amount = amount, Status = "Placed" };
    db.Orders.Add(order);
    db.Outbox.Add(OutboxMessage.For(order.Id, "OrderPlaced", new { order.Id, order.Amount }));
    await db.SaveChangesAsync();                 // one call, one transaction: both rows or none
    return Results.Created($"/orders/{order.Id}", order.Id);
});

app.MapPost("/orders/{id:guid}/pay", async (Guid id, ShopDb db) =>
{
    if (await db.Orders.FindAsync(id) is not { } order) return Results.NotFound();
    if (order.Status == "Paid") return Results.NoContent();
    order.Status = "Paid";
    db.Outbox.Add(OutboxMessage.For(id, "OrderPaid", new { id }));
    try { await db.SaveChangesAsync(); }
    catch (DbUpdateConcurrencyException) { return Results.Conflict(); }   // someone else changed this order first
    return Results.NoContent();
});

app.Run();

[Table("orders")]
class Order
{
    [Column("id")] public Guid Id { get; set; }
    [Column("amount")] public decimal Amount { get; set; }
    [Column("status")] public string Status { get; set; } = "";
    [Timestamp] public uint Version { get; set; }   // PostgreSQL's xmin column: the second of two concurrent saves fails
}

[Table("outbox")]
class OutboxMessage
{
    [Key, Column("seq")] public long Seq { get; set; }   // the key must be seq, not id: EF Core inserts in key order
    [Column("id")] public Guid Id { get; set; }
    [Column("order_id")] public Guid OrderId { get; set; }
    [Column("type")] public string Type { get; set; } = "";
    [Column("payload", TypeName = "jsonb")] public string Payload { get; set; } = "";

    public static OutboxMessage For(Guid orderId, string type, object payload) =>
        new() { Id = Guid.CreateVersion7(), OrderId = orderId, Type = type, Payload = JsonSerializer.Serialize(payload) };
}

class ShopDb(DbContextOptions<ShopDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
}

class OutboxRelay(NpgsqlDataSource db, ILogger<OutboxRelay> log) : BackgroundService
{
    readonly IProducer<string, string> producer = new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = "localhost:9092",
        Acks = Acks.All,            // wait for all in-sync replicas
        EnableIdempotence = true,   // the broker drops the producer's own retries
        MessageTimeoutMs = 30_000,  // default 5 minutes; the transaction below stays open while a publish hangs
        LingerMs = 0,               // each message is awaited, so don't wait 5 ms for a second one
    }).Build();

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var pause = TimeSpan.FromMilliseconds(200);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var sent = await PublishBatchAsync(ct);
                pause = TimeSpan.FromMilliseconds(200);
                if (sent > 0) continue;                  // there may be more: go on at once
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning("Outbox relay: {Error}. Next try in {Pause}", ex.Message, pause);
                await Task.Delay(pause, ct);
                pause = TimeSpan.FromSeconds(Math.Min(pause.TotalSeconds * 2, 10));
                continue;
            }
            await Task.Delay(pause, ct);                 // nothing to send
        }
    }

    async Task<int> PublishBatchAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // One relay at a time. The lock ends with the transaction. 42: any number that nothing else in this database locks.
        // The settings end it after about 30 s if this machine vanishes; with Linux defaults that takes about 2 hours.
        await using var getLock = new NpgsqlCommand("""
            select pg_try_advisory_xact_lock(42),
                   set_config('tcp_keepalives_idle', '10', true), set_config('tcp_keepalives_interval', '5', true),
                   set_config('tcp_keepalives_count', '4', true), set_config('tcp_user_timeout', '30000', true)
            """, conn, tx);
        if (await getLock.ExecuteScalarAsync(ct) is not true) return 0;

        var batch = new List<(long Seq, Message<string, string> Message)>();
        await using (var select = new NpgsqlCommand(
            "select seq, id, order_id, type, payload::text from outbox where published_at is null order by seq limit 100", conn, tx))
        await using (var row = await select.ExecuteReaderAsync(ct))
            while (await row.ReadAsync(ct))
                batch.Add((row.GetInt64(0), new Message<string, string>
                {
                    Key = row.GetGuid(2).ToString(),     // same order, same partition
                    Value = row.GetString(4),
                    Headers = new Headers
                    {
                        { "message-id", Encoding.UTF8.GetBytes(row.GetGuid(1).ToString()) },
                        { "type", Encoding.UTF8.GetBytes(row.GetString(3)) },
                    },
                }));

        var sent = new List<long>();
        Exception? failure = null;
        try
        {
            foreach (var (seq, message) in batch)
            {
                await producer.ProduceAsync("orders", message, ct);
                sent.Add(seq);
            }
        }
        catch (ProduceException<string, string> ex) { failure = ex; }   // stop here: later messages must not overtake this one

        if (sent.Count > 0)
        {
            await using var mark = new NpgsqlCommand("update outbox set published_at = now() where seq = any($1)", conn, tx);
            mark.Parameters.Add(new NpgsqlParameter { Value = sent.ToArray() });
            await mark.ExecuteNonQueryAsync(CancellationToken.None);   // not ct: a stop must not undo the marks
            await tx.CommitAsync(CancellationToken.None);              // a crash before this line sends the batch again
        }
        return failure is null ? sent.Count : throw failure;
    }

    public override void Dispose() { producer.Dispose(); base.Dispose(); }
}

class OrderStatusConsumer(NpgsqlDataSource db, ILogger<OrderStatusConsumer> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        // On .NET 8 or 9, start with "await Task.Yield();": Consume blocks, and the app would never finish starting.
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = "localhost:9092",
            GroupId = "order-status",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,                    // commit only after the work is saved
        }).Build();
        try
        {
            consumer.Subscribe("orders");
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
