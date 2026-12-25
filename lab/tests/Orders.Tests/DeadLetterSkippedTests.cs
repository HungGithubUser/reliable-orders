using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

/// <summary>A message that somebody skipped, and that would work when the topic is read again.</summary>
[Collection(nameof(InfrastructureCollection))]
public class DeadLetterSkippedTests(Infrastructure infra)
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_skipped_message_is_not_applied_after_processed_messages_is_emptied(bool withKey)
    {
        var options = infra.NewKafkaOptions();
        await KafkaTopics.EnsureAsync(options);
        var projector = new OrderSummaryProjector(infra.Db);
        Guid order = Guid.NewGuid(), cancelled = Guid.NewGuid(), next = Guid.NewGuid(), nextId = Guid.NewGuid();
        // The read model does not have this order, so the message fails.
        await ProduceAsync(options, withKey ? order.ToString() : null, cancelled, new OrderCancelled(order, "test", DateTimeOffset.UtcNow));
        await ProduceAsync(options, next.ToString(), nextId, new OrderPlaced(next, "c-1", 10m, DateTimeOffset.UtcNow));
        try
        {
            await ReadTopicAsync();
            Assert.True(await new DeadLetterReplayer(infra.Db, projector).SkipAsync(cancelled, default));

            // Now the read model has the order, so the message would work.
            await infra.ExecuteAsync("insert into order_summaries (order_id, customer_id, amount, status, updated_at) values ($1, 'c-1', 10, 'Placed', now())", order);
            await ReadTopicAsync();
            Assert.Equal("Placed", (await projector.GetAsync(order, default))?.Status);

            // As if the skipped message had been another one with the same id: this one was never skipped.
            await infra.ExecuteAsync("update dead_letters set payload = 'an older message' where message_id = $1", cancelled);
            await ReadTopicAsync();
            Assert.Equal("Cancelled", (await projector.GetAsync(order, default))?.Status);
        }
        finally
        {
            // An open dead letter would make the health checks of other tests Degraded.
            await infra.ExecuteAsync("update dead_letters set resolved_at = now() where resolved_at is null and message_id = $1", cancelled);
        }

        // Empties processed_messages (only these two ids, other tests share the table) and reads the topic with a new consumer group.
        // When the second message is applied, the consumer has handled the first one: both are in partition 0.
        async Task ReadTopicAsync()
        {
            await infra.ExecuteAsync("delete from order_summaries where order_id = $1", next);
            await infra.ExecuteAsync("delete from processed_messages where message_id in ($1, $2)", cancelled, nextId);
            var group = new KafkaOptions { BootstrapServers = options.BootstrapServers, Topic = options.Topic, ConsumerGroup = $"order-summaries-{Guid.NewGuid():N}" };
            var consumer = new OrderEventsConsumer(group, projector, infra.Db, NullLogger<OrderEventsConsumer>.Instance);
            await consumer.StartAsync(default);
            try
            {
                for (var deadline = DateTime.UtcNow.AddSeconds(60); await projector.GetAsync(next, default) is null; await Task.Delay(100))
                    Assert.True(DateTime.UtcNow < deadline, "The second message was not applied in 60 s");
            }
            finally
            {
                await consumer.StopAsync(default);
            }
        }
    }

    private static async Task ProduceAsync(KafkaOptions options, string? key, Guid id, OrderEvent e)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = options.BootstrapServers }).Build();
        await producer.ProduceAsync(new TopicPartition(options.Topic, 0), new Message<string, string>
        {
            Key = key!,
            Value = EventSerializer.Serialize(e),
            Headers = new Headers
            {
                { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(id.ToString()) },
                { MessageHeaders.Type, Encoding.UTF8.GetBytes(e.GetType().Name) },
            },
        });
    }
}
