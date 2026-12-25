using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// Dead-letter queues on RabbitMQ 4.4.2 (RabbitMQ.Client 7, real broker): a rejected message and its x-death header, a retry
// through a wait queue, and two traps: arguments cannot be added to an existing queue, and basic.nack with requeue: true
// loops past a quorum queue's delivery limit. The version is pinned because 4.3 changed what counts towards that limit.
// Timings are printed; the asserts only use the lower bounds the broker guarantees, so they also hold on a slow machine.
public sealed class DeadLetterQueueTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int DeliveryLimit = 3;
    const int TimerSlackMs = 50;                           // the broker's timer and this process's clock are not the same
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.4.2-alpine").Build();
    IConnection _connection = null!;

    public async Task InitializeAsync()
    {
        await _rabbit.StartAsync();
        _connection = await new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) }.CreateConnectionAsync();
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _rabbit.DisposeAsync();
    }

    [Fact]
    public async Task Nack_without_requeue_moves_the_message_to_the_dead_letter_queue_with_an_x_death_header()
    {
        await DeclareOrdersWithDlqAsync("classic");
        await using var channel = await _connection.CreateChannelAsync();
        await PublishAsync(channel, "orders");

        var message = await GetAsync(channel, "orders");
        await channel.BasicNackAsync(message.DeliveryTag, multiple: false, requeue: false);

        var dead = await GetAsync(channel, "orders.dlq");
        output.WriteLine($"in orders.dlq: {dead.BasicProperties.MessageId}, x-death: {Describe(dead.BasicProperties)}");
        Assert.Equal("order-1", dead.BasicProperties.MessageId);
        Assert.Equal("queue=orders reason=rejected count=1", Describe(dead.BasicProperties));
        Assert.Equal(0u, await MessageCountAsync("orders"));
    }

    // Trap 1
    [Fact]
    public async Task Declaring_an_existing_queue_again_with_a_dead_letter_exchange_is_refused_and_closes_the_channel()
    {
        await using var setup = await _connection.CreateChannelAsync();
        await setup.ExchangeDeclareAsync("demo.dlx", ExchangeType.Direct, durable: true);
        await setup.QueueDeclareAsync("legacy", durable: true, exclusive: false, autoDelete: false);

        await using var channel = await _connection.CreateChannelAsync();
        var e = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            channel.QueueDeclareAsync("legacy", durable: true, exclusive: false, autoDelete: false,
                arguments: new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "demo.dlx" }));

        output.WriteLine($"{e.ShutdownReason?.ReplyCode} {e.ShutdownReason?.ReplyText}");
        Assert.Equal((ushort?)406, e.ShutdownReason?.ReplyCode);
        Assert.Contains("PRECONDITION_FAILED - inequivalent arg 'x-dead-letter-exchange' for queue 'legacy'", e.ShutdownReason?.ReplyText);
        Assert.False(channel.IsOpen);
        // The queue itself is unchanged: declaring it without the argument still works.
        await setup.QueueDeclareAsync("legacy", durable: true, exclusive: false, autoDelete: false);
    }

    // Trap 2
    [Fact]
    public async Task Nack_with_requeue_is_a_hot_loop_that_the_delivery_limit_does_not_stop()
    {
        await DeclareOrdersWithDlqAsync("quorum", ("x-delivery-limit", DeliveryLimit));
        await using var channel = await _connection.CreateChannelAsync();
        await PublishAsync(channel, "orders");

        var deliveries = 0;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            Interlocked.Increment(ref deliveries);
            await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
        };
        await channel.BasicConsumeAsync("orders", autoAck: false, consumer);
        await Task.Delay(TimeSpan.FromSeconds(2));
        var inTwoSeconds = Volatile.Read(ref deliveries);
        var deadLettered = await MessageCountAsync("orders.dlq");
        output.WriteLine($"nack with requeue: true, delivery limit {DeliveryLimit}: {inTwoSeconds} deliveries in 2 s, {deadLettered} messages in the DLQ");

        await WaitUntilAsync(() => Volatile.Read(ref deliveries) > 20, 30); // far past the limit, however slow the machine
        await channel.CloseAsync();
        await WaitUntilAsync(async () => await MessageCountAsync("orders") == 1, 15);  // still in the work queue, not given up
        Assert.Equal(0u, await MessageCountAsync("orders.dlq"));
    }

    [Fact]
    public async Task Closing_the_channel_without_an_ack_does_count_and_the_fourth_delivery_is_the_last()
    {
        await DeclareOrdersWithDlqAsync("quorum", ("x-delivery-limit", DeliveryLimit));
        await using (var setup = await _connection.CreateChannelAsync())
            await PublishAsync(setup, "orders");

        var deliveries = 0;
        while (await MessageCountAsync("orders.dlq") == 0 && deliveries < 20)
        {
            await using var channel = await _connection.CreateChannelAsync();
            var got = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await channel.BasicQosAsync(0, prefetchCount: 1, global: false);
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, _) => { got.TrySetResult(); return Task.CompletedTask; };
            await channel.BasicConsumeAsync("orders", autoAck: false, consumer);
            // No delivery: the message is on its way to the DLQ. The loop condition decides.
            if (await Task.WhenAny(got.Task, Task.Delay(TimeSpan.FromSeconds(5))) == got.Task) deliveries++;
            await channel.CloseAsync();                    // the consumer dies holding the message
        }

        await using var reader = await _connection.CreateChannelAsync();
        var dead = await GetAsync(reader, "orders.dlq");
        output.WriteLine($"channel closed without an ack, delivery limit {DeliveryLimit}: {deliveries} deliveries, then the DLQ, x-death: {Describe(dead.BasicProperties)}");
        Assert.Equal(DeliveryLimit + 1, deliveries);
        Assert.Equal("queue=orders reason=delivery_limit count=1", Describe(dead.BasicProperties));
    }

    [Fact]
    public async Task A_wait_queue_brings_a_rejected_message_back_after_its_ttl_and_x_death_counts_the_attempts()
    {
        await using var channel = await _connection.CreateChannelAsync();
        await channel.ExchangeDeclareAsync("work.main", ExchangeType.Direct, durable: true);
        await channel.ExchangeDeclareAsync("work.retry", ExchangeType.Direct, durable: true);
        // work queue: rejected messages go to the retry exchange
        await channel.QueueDeclareAsync("work", durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "work.retry" });
        await channel.QueueBindAsync("work", "work.main", "work");
        // wait queue: holds a message for 1 s, then dead-letters it back to the work queue
        await channel.QueueDeclareAsync("work.wait-1s", durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-message-ttl"] = 1000, ["x-dead-letter-exchange"] = "work.main" });
        await channel.QueueBindAsync("work.wait-1s", "work.retry", "work");

        var clock = Stopwatch.StartNew();
        var rejectedAt = TimeSpan.Zero;
        var attempts = new ConcurrentQueue<(double SinceRejectionMs, long RejectedCount, string XDeath)>();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            attempts.Enqueue(((clock.Elapsed - rejectedAt).TotalMilliseconds, RejectedCount(ea.BasicProperties, "work"), Describe(ea.BasicProperties)));
            if (attempts.Count == 3)
            {
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
                done.TrySetResult();
                return;
            }
            rejectedAt = clock.Elapsed;
            await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false);
        };
        await channel.BasicConsumeAsync("work", autoAck: false, consumer);
        await PublishAsync(channel, "work", exchange: "work.main");
        await done.Task.WaitAsync(TimeSpan.FromSeconds(60));

        var seen = attempts.ToArray();
        output.WriteLine($"attempt 1: x-death: {seen[0].XDeath}");
        for (var i = 1; i < seen.Length; i++)
            output.WriteLine($"attempt {i + 1}: {seen[i].SinceRejectionMs:F0} ms after the previous rejection, x-death: {seen[i].XDeath}");
        Assert.Equal([0L, 1L, 2L], seen.Select(a => a.RejectedCount));
        Assert.All(seen.Skip(1), a => Assert.True(a.SinceRejectionMs >= 1000 - TimerSlackMs, $"came back after {a.SinceRejectionMs:F0} ms"));
        Assert.Contains("queue=work reason=rejected count=2", seen[2].XDeath);
    }

    // The quorum queue's own delayed retry (RabbitMQ 4.3 and later) instead of a wait queue.
    [Theory]
    [InlineData("reject")]
    [InlineData("nack")]
    public async Task Delayed_retry_on_a_quorum_queue_ends_at_the_delivery_limit_with_reject_but_not_with_nack(string answer)
    {
        await DeclareOrdersWithDlqAsync("quorum", ("x-delivery-limit", DeliveryLimit),
            ("x-delayed-retry-type", "all"), ("x-delayed-retry-min", 1000), ("x-delayed-retry-max", 30_000));
        await using var channel = await _connection.CreateChannelAsync();
        await PublishAsync(channel, "orders");

        var clock = Stopwatch.StartNew();
        var arrivals = new ConcurrentQueue<double>();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            arrivals.Enqueue(clock.Elapsed.TotalSeconds);
            if (answer == "reject") await channel.BasicRejectAsync(ea.DeliveryTag, requeue: true);
            else await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
        };
        await channel.BasicConsumeAsync("orders", autoAck: false, consumer);

        if (answer == "reject")
            await WaitUntilAsync(async () => await MessageCountAsync("orders.dlq") == 1, 60);
        else
        {
            await Task.Delay(TimeSpan.FromSeconds(12));
            output.WriteLine($"nack: {arrivals.Count} deliveries in 12 s");
            await WaitUntilAsync(() => arrivals.Count > DeliveryLimit + 1, 60); // past the limit
        }

        var at = arrivals.ToArray();
        var deadLettered = await MessageCountAsync("orders.dlq");
        output.WriteLine($"{answer} with requeue: true, delivered at {string.Join(", ", at.Select(s => $"{s:F2}"))} s; {deadLettered} messages in the DLQ");
        var gaps = at.Skip(1).Zip(at, (next, previous) => (next - previous) * 1000).ToArray();
        if (answer == "reject")
        {
            Assert.Equal(DeliveryLimit + 1, at.Length);
            for (var i = 0; i < gaps.Length; i++)          // the delay grows: 1 s, 2 s, 3 s
                Assert.True(gaps[i] >= (i + 1) * 1000 - TimerSlackMs, $"retry {i + 1} came after {gaps[i]:F0} ms");
        }
        else
        {
            Assert.All(gaps, gap => Assert.True(gap >= 1000 - TimerSlackMs, $"came back after {gap:F0} ms"));
            Assert.Equal(0u, deadLettered);
        }
    }

    // The setup of the post: a dead-letter exchange, a queue bound to it, and the work queue's arguments.
    async Task DeclareOrdersWithDlqAsync(string queueType, params (string Name, object Value)[] extra)
    {
        await using var channel = await _connection.CreateChannelAsync();
        await channel.ExchangeDeclareAsync("demo.dlx", ExchangeType.Direct, durable: true);
        await channel.QueueDeclareAsync("orders.dlq", durable: true, exclusive: false, autoDelete: false);
        await channel.QueueBindAsync("orders.dlq", "demo.dlx", routingKey: "orders");
        var arguments = new Dictionary<string, object?>
        {
            ["x-queue-type"] = queueType,
            ["x-dead-letter-exchange"] = "demo.dlx",
            ["x-dead-letter-routing-key"] = "orders",
        };
        foreach (var (name, value) in extra) arguments[name] = value;
        await channel.QueueDeclareAsync("orders", durable: true, exclusive: false, autoDelete: false, arguments);
    }

    static async Task PublishAsync(IChannel channel, string routingKey, string exchange = "") =>
        await channel.BasicPublishAsync(exchange, routingKey, mandatory: true, new BasicProperties { Persistent = true, MessageId = "order-1" }, new byte[] { 1 });

    static async Task<BasicGetResult> GetAsync(IChannel channel, string queue)
    {
        BasicGetResult? result = null;
        await WaitUntilAsync(async () => (result = await channel.BasicGetAsync(queue, autoAck: false)) is not null, 15);
        return result!;
    }

    async Task<uint> MessageCountAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        return (await channel.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    static IEnumerable<(string Queue, string Reason, long Count)> Deaths(IReadOnlyBasicProperties props)
    {
        if (props.Headers?.TryGetValue("x-death", out var raw) != true || raw is not IList<object> deaths)
            return [];
        return deaths.Cast<IDictionary<string, object?>>()
            .Select(d => (Encoding.UTF8.GetString((byte[])d["queue"]!), Encoding.UTF8.GetString((byte[])d["reason"]!), (long)d["count"]!));
    }

    static long RejectedCount(IReadOnlyBasicProperties props, string queue) =>
        Deaths(props).Where(d => d.Queue == queue && d.Reason == "rejected").Sum(d => d.Count);

    static string Describe(IReadOnlyBasicProperties props) =>
        Deaths(props).Any() ? string.Join("; ", Deaths(props).Select(d => $"queue={d.Queue} reason={d.Reason} count={d.Count}")) : "none";

    static Task WaitUntilAsync(Func<bool> condition, int seconds) => WaitUntilAsync(() => Task.FromResult(condition()), seconds);

    static async Task WaitUntilAsync(Func<Task<bool>> condition, int seconds)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException();
            await Task.Delay(50);
        }
    }
}
