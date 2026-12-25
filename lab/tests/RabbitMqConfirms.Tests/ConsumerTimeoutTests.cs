using System.Collections.Concurrent;
using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// RabbitMQ's delivery acknowledgement timeout (consumer timeout), set per queue with x-consumer-timeout, on a quorum queue.
// A handler that holds a message longer than the timeout: what the broker does to the consumer, the message, and the late ack.
public sealed class ConsumerTimeoutTests(ITestOutputHelper output)
{
    const int TimeoutMs = 5000;

    [Theory]
    [InlineData("rabbitmq:4.1-alpine")]
    [InlineData("rabbitmq:4.4-alpine")]
    public async Task A_handler_slower_than_the_consumer_timeout_loses_the_message_to_another_consumer(string image)
    {
        await using var rabbit = new RabbitMqBuilder(image).Build();
        await rabbit.StartAsync();
        await using var _connection = await new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) }.CreateConnectionAsync();

        var clock = Stopwatch.StartNew();
        var log = new ConcurrentQueue<string>();
        void Log(string line) => log.Enqueue($"{clock.Elapsed.TotalSeconds,5:F1}s {line}");

        var queue = $"orders-{Guid.NewGuid():N}";
        await using (var setup = await _connection.CreateChannelAsync())
        {
            await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-consumer-timeout"] = TimeoutMs,
            });
            for (var i = 1; i <= 3; i++)
                await setup.BasicPublishAsync("", queue, mandatory: false, new BasicProperties { Persistent = true, MessageId = $"order-{i}" }, new byte[] { 1 });
        }

        // Slow: prefetch 1, takes the first message and holds it (a handler still working) without acking.
        var slowChannel = await _connection.CreateChannelAsync();
        await slowChannel.BasicQosAsync(0, 1, false);
        slowChannel.ChannelShutdownAsync += (_, ea) => { Log($"slow channel closed: {ea.ReplyCode} {ea.ReplyText}"); return Task.CompletedTask; };
        BasicDeliverEventArgs? held = null;
        var slow = new AsyncEventingBasicConsumer(slowChannel);
        slow.ReceivedAsync += (_, ea) => { held ??= ea; Log($"slow got {ea.BasicProperties.MessageId}, starts working"); return Task.CompletedTask; };
        slow.UnregisteredAsync += (_, _) => { Log($"slow consumer unregistered, channel open: {slowChannel.IsOpen}"); return Task.CompletedTask; };
        await slowChannel.BasicConsumeAsync(queue, autoAck: false, slow);

        await WaitUntilAsync(() => held is not null, 10);

        // Other: a second consumer that acks immediately, started after the slow one has its message.
        var otherGot = new ConcurrentQueue<(string Id, bool Redelivered, double At)>();
        await using var otherChannel = await _connection.CreateChannelAsync();
        var other = new AsyncEventingBasicConsumer(otherChannel);
        other.ReceivedAsync += async (_, ea) =>
        {
            otherGot.Enqueue((ea.BasicProperties.MessageId!, ea.Redelivered, clock.Elapsed.TotalSeconds));
            Log($"other got {ea.BasicProperties.MessageId} redelivered={ea.Redelivered}");
            await otherChannel.BasicAckAsync(ea.DeliveryTag, false);
        };
        await otherChannel.BasicConsumeAsync(queue, autoAck: false, other);

        var heldId = held!.BasicProperties.MessageId!;
        await WaitUntilAsync(() => otherGot.Any(m => m.Id == heldId), 120);
        var takenAt = otherGot.First(m => m.Id == heldId).At;

        // The slow handler finishes and acks.
        string lateAck;
        try
        {
            await slowChannel.BasicAckAsync(held.DeliveryTag, false);
            await Task.Delay(1000);
            lateAck = slowChannel.IsOpen ? "no error (channel still open)" : $"channel closed: {slowChannel.CloseReason?.ReplyCode} {slowChannel.CloseReason?.ReplyText}";
        }
        catch (Exception ex) { lateAck = $"{ex.GetType().Name}: {ex.Message}"; }
        Log($"slow acks late: {lateAck}");
        await Task.Delay(1000);

        foreach (var line in log) output.WriteLine(line);
        output.WriteLine($"{image} timeout {TimeoutMs / 1000} s: the held message went to the other consumer after {takenAt:F1} s");
        var redelivery = otherGot.First(m => m.Id == heldId);
        Assert.True(redelivery.Redelivered);
        Assert.Equal(3, otherGot.Select(m => m.Id).Distinct().Count());   // the other consumer got all three, including the held one
    }

    static async Task WaitUntilAsync(Func<bool> condition, int seconds)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException();
            await Task.Delay(50);
        }
    }
}
