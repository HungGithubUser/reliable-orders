using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;
using Xunit;
using Xunit.Abstractions;

public record OutboxRow(string RoutingKey, byte[] Body);

class Printed(ILogger logger)
{
    public async Task DeclareDlq(IChannel channel)
    {
// >>> printed: rabbitmq-dead 1
await channel.ExchangeDeclareAsync("demo.dlx", "direct", durable: true);
await channel.QueueDeclareAsync("orders.dlq", durable: true, exclusive: false, autoDelete: false);
await channel.QueueBindAsync("orders.dlq", "demo.dlx", routingKey: "orders");

await channel.QueueDeclareAsync("orders", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?>
    {
        ["x-dead-letter-exchange"] = "demo.dlx",
        ["x-dead-letter-routing-key"] = "orders"
    });
// <<<
    }
    public async Task HandleShop(IChannel channel, BasicDeliverEventArgs ea, string eventName, string message, Func<string, string, Task> ProcessEvent)
    {
// >>> printed: rabbitmq-dead 2
try
{
    await ProcessEvent(eventName, message);
}
catch (Exception ex)
{
    logger.LogWarning(ex, "Processing failed, dead-lettering {EventName}", eventName);
    await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
    return;
}
await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);   // outside the try: never nack after an ack
// <<<
    }
    public async Task DeclareWait(IChannel channel)
    {
// >>> printed: rabbitmq-dead 5
await channel.ExchangeDeclareAsync("work.main", "direct", durable: true);
await channel.ExchangeDeclareAsync("work.retry", "direct", durable: true);

// work queue: rejected messages go to the retry exchange
await channel.QueueDeclareAsync("work", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "work.retry" });
await channel.QueueBindAsync("work", "work.main", "work");

// wait queue: holds a message for 1 s, then dead-letters it back to the work queue
await channel.QueueDeclareAsync("work.wait-1s", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?>
    {
        ["x-message-ttl"] = 1000,
        ["x-dead-letter-exchange"] = "work.main"
    });
await channel.QueueBindAsync("work.wait-1s", "work.retry", "work");
// <<<
    }
// >>> printed: rabbitmq-dead 6
static long RejectedCount(IReadOnlyBasicProperties props, string queue)
{
    if (props.Headers?.TryGetValue("x-death", out var raw) != true || raw is not IList<object> deaths)
        return 0;

    return deaths.Cast<IDictionary<string, object?>>()
        .Where(d => Encoding.UTF8.GetString((byte[])d["queue"]!) == queue
                 && Encoding.UTF8.GetString((byte[])d["reason"]!) == "rejected")
        .Sum(d => (long)d["count"]!);
}
// <<<
    public static long Count(IReadOnlyBasicProperties p, string q) => RejectedCount(p, q);
    public async Task DelayedRetry(IChannel channel, BasicDeliverEventArgs ea)
    {
// >>> printed: rabbitmq-dead 7
await channel.QueueDeclareAsync("orders", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?>
    {
        ["x-queue-type"] = "quorum",
        ["x-dead-letter-exchange"] = "demo.dlx",
        ["x-dead-letter-routing-key"] = "orders",
        ["x-delivery-limit"] = 3,
        ["x-delayed-retry-type"] = "all",
        ["x-delayed-retry-min"] = 1000,      // ms
        ["x-delayed-retry-max"] = 30_000
    });

// in the handler, when the error may pass:
await channel.BasicRejectAsync(ea.DeliveryTag, requeue: true);   // reject, not nack
// <<<
    }
    public async Task DeclareDelayed(IChannel channel)
    {
// >>> printed: rabbitmq-dead 7
await channel.QueueDeclareAsync("orders", durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?>
    {
        ["x-queue-type"] = "quorum",
        ["x-dead-letter-exchange"] = "demo.dlx",
        ["x-dead-letter-routing-key"] = "orders",
        ["x-delivery-limit"] = 3,
        ["x-delayed-retry-type"] = "all",
        ["x-delayed-retry-min"] = 1000,      // ms
        ["x-delayed-retry-max"] = 30_000
    });
// <<<
    }
    public void Subscribe(AsyncEventingBasicConsumer consumer, IChannel channel, Func<BasicDeliverEventArgs, CancellationToken, Task> HandleAsync)
    {
// >>> printed: rabbitmq-async 2
consumer.ReceivedAsync += async (_, ea) =>
{
    try
    {
        await HandleAsync(ea, ea.CancellationToken);
    }
    catch (OperationCanceledException) when (ea.CancellationToken.IsCancellationRequested)
    {
        return;   // the channel is closing: no nack, the broker requeues the message
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "Handler failed for {MessageId}", ea.BasicProperties.MessageId);
        try
        {
            // to the DLX if the queue has one; no token here, a cancelled one would skip the nack
            await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
        }
        catch (Exception nackEx)
        {
            // channel already closed: the broker requeues the message anyway
            logger.LogWarning(nackEx, "Nack failed for {MessageId}", ea.BasicProperties.MessageId);
        }
        return;
    }
    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);   // outside the try: never nack after an ack
};
// <<<
    }
    public async Task Confirms(IConnection connection, string queue, BasicProperties persistent, byte[] body)
    {
// >>> printed: rabbitmq-publisher 2
var options = new CreateChannelOptions(
    publisherConfirmationsEnabled: true,
    publisherConfirmationTrackingEnabled: true);
await using var channel = await connection.CreateChannelAsync(options);

try
{
    await channel.BasicPublishAsync("", queue, mandatory: false, persistent, body);
}
catch (PublishException e) when (!e.IsReturn)
{
    // basic.nack: the broker did not take the message. Retry, park it, or fail the operation.
}
// <<<
    }
    public async Task Batch(IChannel channel, string exchange, List<OutboxRow> batch, BasicProperties persistent,
        Func<OutboxRow, Exception, Task> RecordFailureAsync, Func<OutboxRow, Task> MarkSentAsync, CancellationToken ct)
    {
// >>> printed: rabbitmq-publisher 3
// ct: cancelled after your publish timeout, because the client sets none
var pending = new List<(OutboxRow Row, Task Publish)>();
foreach (var row in batch)
    pending.Add((row, channel.BasicPublishAsync(exchange, row.RoutingKey, mandatory: true, persistent, row.Body, ct).AsTask()));

foreach (var (row, publish) in pending)
{
    try { await publish; }
    catch (Exception e)             // nack or return (PublishException), or the connection was lost
    {
        await RecordFailureAsync(row, e);   // retried on the next pass; count only a PublishException as an attempt
        continue;
    }
    await MarkSentAsync(row);       // outside the try: a database error is not a failed publish
}
// <<<
    }
}

public class RabbitRuns(ITestOutputHelper output)
{
    readonly Printed p = new(NullLogger.Instance);
    static byte[] B(string s) => Encoding.UTF8.GetBytes(s);
    static async Task<IConnection> Connect(RabbitMqContainer c) => await new ConnectionFactory { Uri = new Uri(c.GetConnectionString()) }.CreateConnectionAsync();
    async Task<string> Queues(RabbitMqContainer c) { var r = await c.ExecAsync(["rabbitmqctl", "-q", "list_queues", "name", "messages_ready", "messages_unacknowledged"]); output.WriteLine(r.Stdout); return r.Stdout.Replace("\t", " "); }

    [Fact]
    public async Task Dead_letter_queue_and_the_fixed_consumer()
    {
        await using var c = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build(); await c.StartAsync();
        await using var conn = await Connect(c); await using var ch = await conn.CreateChannelAsync();
        await p.DeclareDlq(ch);
        var consumer = new AsyncEventingBasicConsumer(ch); var handled = 0;
        p.Subscribe(consumer, ch, (ea, _) => { Interlocked.Increment(ref handled); return Encoding.UTF8.GetString(ea.Body.Span) == "bad" ? throw new Exception("bad") : Task.CompletedTask; });
        await ch.BasicConsumeAsync("orders", autoAck: false, consumer);
        foreach (var s in new[] { "a", "bad", "b" }) await ch.BasicPublishAsync("", "orders", B(s));
        await Task.Delay(3000);
        var q = await Queues(c); output.WriteLine($"handler calls {handled}");
        Assert.Equal(3, handled); Assert.Contains("orders 0 0", q); Assert.Contains("orders.dlq 1 0", q);
    }

    [Fact]
    public async Task Wait_queue_and_the_count()
    {
        await using var c = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build(); await c.StartAsync();
        await using var conn = await Connect(c); await using var ch = await conn.CreateChannelAsync();
        await p.DeclareWait(ch);
        var seen = new List<string>(); var sw = System.Diagnostics.Stopwatch.StartNew();
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var n = Printed.Count(ea.BasicProperties, "work"); seen.Add($"{n}@{sw.ElapsedMilliseconds}ms");
            if (n < 3) await ch.BasicNackAsync(ea.DeliveryTag, false, requeue: false); else await ch.BasicAckAsync(ea.DeliveryTag, false);
        };
        await ch.BasicConsumeAsync("work", false, consumer);
        await ch.BasicPublishAsync("work.main", "work", B("x"));
        await Task.Delay(6000);
        output.WriteLine(string.Join(", ", seen)); await Queues(c);
        Assert.Equal(["0", "1", "2", "3"], seen.Select(s => s[..1]));
    }

    [Fact]
    public async Task Delayed_retry_on_a_quorum_queue()
    {
        await using var c = new RabbitMqBuilder("rabbitmq:4.4-alpine").Build(); await c.StartAsync();
        await using var conn = await Connect(c); await using var ch = await conn.CreateChannelAsync();
        await ch.ExchangeDeclareAsync("demo.dlx", "direct", durable: true);
        await ch.QueueDeclareAsync("orders.dlq", durable: true, exclusive: false, autoDelete: false);
        await ch.QueueBindAsync("orders.dlq", "demo.dlx", "orders");
        await p.DeclareDelayed(ch);
        var seen = new List<long>(); var sw = System.Diagnostics.Stopwatch.StartNew();
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += async (_, ea) => { seen.Add(sw.ElapsedMilliseconds); await ch.BasicRejectAsync(ea.DeliveryTag, requeue: true); };
        await ch.BasicConsumeAsync("orders", false, consumer);
        await ch.BasicPublishAsync("", "orders", B("x"));
        await Task.Delay(15000);
        output.WriteLine("delivered at ms: " + string.Join(", ", seen)); var q = await Queues(c);
        Assert.Contains("orders.dlq 1 0", q);
    }

    [Fact]
    public async Task Batch_with_confirms()
    {
        await using var c = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build(); await c.StartAsync();
        await using var conn = await Connect(c); await using var ch = await conn.CreateChannelAsync(new CreateChannelOptions(true, true));
        await ch.QueueDeclareAsync("q", true, false, false);
        int ok = 0, bad = 0;
        await p.Batch(ch, "", [new("q", B("1")), new("missing", B("2")), new("q", B("3"))], new BasicProperties { Persistent = true },
            (_, e) => { bad++; output.WriteLine(e.GetType().Name); return Task.CompletedTask; }, _ => { ok++; return Task.CompletedTask; }, default);
        await p.Confirms(conn, "q", new BasicProperties { Persistent = true }, B("4"));
        Assert.Equal((2, 1), (ok, bad)); Assert.Contains("q 3 0", await Queues(c));
    }
}
