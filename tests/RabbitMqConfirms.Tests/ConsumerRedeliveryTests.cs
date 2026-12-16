using System.Collections.Concurrent;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// What a consumer crash does to the messages it was holding, with manual acks and with autoAck (RabbitMQ.Client 7, real broker).
// The "crash" is closing the channel without acknowledging, which is what the broker sees when a process dies.
public sealed class ConsumerRedeliveryTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Messages = 10;
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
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
    public async Task With_manual_acks_a_crash_redelivers_exactly_the_unacked_messages()
    {
        var queue = await QueueWithMessagesAsync();

        // First consumer: prefetch 5, acks two messages after "processing" them, then dies holding the rest.
        var crashed = await _connection.CreateChannelAsync();
        await crashed.BasicQosAsync(0, prefetchCount: 5, global: false);
        var delivered = new ConcurrentQueue<int>();
        var acked = 0;
        var consumer = new AsyncEventingBasicConsumer(crashed);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            delivered.Enqueue(Id(ea));
            if (Interlocked.Increment(ref acked) <= 2)
                await crashed.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };
        await crashed.BasicConsumeAsync(queue, autoAck: false, consumer);
        await WaitUntilAsync(() => delivered.Count == 7);  // 2 acked + 5 held: prefetch keeps 5 unacked in flight
        await Task.Delay(500);
        var heldAtCrash = delivered.Count - 2;
        await crashed.CloseAsync();                        // the process dies

        var second = await DrainAsync(queue);
        output.WriteLine($"manual ack: first consumer got {delivered.Count}, acked 2, held {heldAtCrash}; after the crash: {second.Count} delivered, {second.Count(m => m.Redelivered)} flagged Redelivered");
        Assert.Equal(5, heldAtCrash);                                 // never more than the prefetch
        Assert.Equal(Messages - 2, second.Count);                     // nothing lost: everything not acked comes back
        Assert.Equal(heldAtCrash, second.Count(m => m.Redelivered));  // and the ones it was holding say so
    }

    [Fact]
    public async Task With_autoAck_a_crash_loses_every_message_that_was_delivered_but_not_processed()
    {
        var queue = await QueueWithMessagesAsync();

        var crashed = await _connection.CreateChannelAsync();
        await crashed.BasicQosAsync(0, prefetchCount: 5, global: false); // ignored with autoAck
        var delivered = new ConcurrentQueue<int>();
        var consumer = new AsyncEventingBasicConsumer(crashed);
        consumer.ReceivedAsync += (_, ea) => { delivered.Enqueue(Id(ea)); return Task.CompletedTask; };
        await crashed.BasicConsumeAsync(queue, autoAck: true, consumer);
        await WaitUntilAsync(() => delivered.Count == Messages);
        const int processed = 2;                           // the handler had finished two when the process died
        await crashed.CloseAsync();

        var second = await DrainAsync(queue);
        output.WriteLine($"autoAck: first consumer got {delivered.Count} (prefetch ignored), processed {processed}; after the crash: {second.Count} delivered, {delivered.Count - processed} lost");
        Assert.Equal(Messages, delivered.Count);           // the broker pushed everything at once
        Assert.Empty(second);                              // and considers all of it delivered: 8 unprocessed messages are gone
    }

    async Task<List<BasicDeliverEventArgs>> DrainAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        var received = new ConcurrentQueue<BasicDeliverEventArgs>();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            received.Enqueue(ea);
            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
        };
        await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
        var last = -1;
        while (received.Count != last)                     // stop once nothing new arrived for a second
        {
            last = received.Count;
            await Task.Delay(1000);
        }
        return [.. received];
    }

    async Task<string> QueueWithMessagesAsync()
    {
        var queue = $"orders-{Guid.NewGuid():N}";
        await using var channel = await _connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);
        for (var i = 1; i <= Messages; i++)
            await channel.BasicPublishAsync("", queue, mandatory: false, new BasicProperties { Persistent = true, MessageId = i.ToString() }, new byte[] { 1 });
        return queue;
    }

    static int Id(BasicDeliverEventArgs ea) => int.Parse(ea.BasicProperties.MessageId!);

    static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException();
            await Task.Delay(20);
        }
    }
}
