using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

/// <summary>What replaying or skipping a parked message leaves behind for the messages that arrive later.</summary>
[Collection(nameof(InfrastructureCollection))]
public class DeadLetterReplayTests(Infrastructure infra)
{
    [Fact]
    public async Task A_skipped_message_is_not_applied_when_it_is_delivered_again()
    {
        var projector = new OrderSummaryProjector(infra.Db);
        var order = Guid.NewGuid();
        var (messageId, payload) = await ParkOrderPlacedAsync(order);

        Assert.True(await new DeadLetterReplayer(infra.Db, projector).SkipAsync(messageId, default));

        // The projector bug is fixed since, and the message comes back: a group reset to earliest, say.
        Assert.False(await projector.HandleAsync(messageId, nameof(OrderPlaced), payload, default));
        Assert.Null(await projector.GetAsync(order, default));
    }

    [Fact]
    public async Task A_message_that_a_replay_has_already_applied_cannot_be_skipped()
    {
        var projector = new OrderSummaryProjector(infra.Db);
        var replayer = new DeadLetterReplayer(infra.Db, projector);
        var order = Guid.NewGuid();
        var (messageId, payload) = await ParkOrderPlacedAsync(order);
        await projector.HandleAsync(messageId, nameof(OrderPlaced), payload, default); // the replay applied it and has not marked it yet

        Assert.False(await replayer.SkipAsync(messageId, default)); // too late: "skipped" would not be true

        await replayer.ReplayAsync(order.ToString(), default);
        Assert.Equal(1, await infra.CountAsync("select count(*) from dead_letters where message_id = $1 and resolution = 'replayed'", messageId));
    }

    /// <summary>One replica parks a slow message without a key while another replica applies it. A replay works by key and cannot reach
    /// it, so the skip must close it; otherwise the service reports an open dead letter forever.</summary>
    [Fact]
    public async Task A_message_without_a_key_that_was_applied_anyway_is_closed_by_a_skip()
    {
        var projector = new OrderSummaryProjector(infra.Db);
        var order = Guid.NewGuid();
        var (messageId, payload) = await ParkOrderPlacedAsync(order);
        await infra.ExecuteAsync("update dead_letters set entity_key = null where message_id = $1", messageId);
        await projector.HandleAsync(messageId, nameof(OrderPlaced), payload, default);

        Assert.False(await new DeadLetterReplayer(infra.Db, projector).SkipAsync(messageId, default)); // it was applied, not skipped

        Assert.Equal(1, await infra.CountAsync("select count(*) from dead_letters where message_id = $1 and resolution = 'replayed' and resolved_at is not null", messageId));
        Assert.NotNull(await projector.GetAsync(order, default));
    }

    [Fact]
    public async Task A_message_that_is_skipped_during_a_replay_stays_recorded_as_skipped()
    {
        var projector = new OrderSummaryProjector(infra.Db);
        var order = Guid.NewGuid();
        var (messageId, _) = await ParkOrderPlacedAsync(order);

        // A skip that has not committed yet: the replay still sees the message as open, then waits for its id.
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var skip = await other.BeginTransactionAsync();
        await using (var cmd = new NpgsqlCommand($"""
            update dead_letters set resolved_at = now(), resolution = 'skipped' where message_id = '{messageId}';
            insert into processed_messages (consumer, message_id) values ('{OrderSummaryProjector.ConsumerName}', '{messageId}')
            """, other, skip)) await cmd.ExecuteNonQueryAsync();
        var replay = new DeadLetterReplayer(infra.Db, projector).ReplayAsync(order.ToString(), default);
        await EventuallyAsync(async () => await infra.CountAsync("select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query like 'insert into processed_messages%'") == 1);
        await skip.CommitAsync();

        Assert.Equal(0, (await replay).Replayed);
        Assert.Null(await projector.GetAsync(order, default));
        Assert.Equal(1, await infra.CountAsync("select count(*) from dead_letters where message_id = $1 and resolution = 'skipped'", messageId));
    }

    [Fact]
    public async Task A_message_that_arrives_while_the_last_parked_one_is_being_resolved_is_applied()
    {
        var options = infra.NewKafkaOptions();
        await KafkaTopics.EnsureAsync(options);
        var projector = new OrderSummaryProjector(infra.Db);
        var order = Guid.NewGuid();
        var (first, payload) = await ParkOrderPlacedAsync(order);

        // The replayer applied the parked OrderPlaced and is marking it resolved when OrderPaid arrives.
        await projector.HandleAsync(first, nameof(OrderPlaced), payload, default);
        await using var replayer = await infra.Db.OpenConnectionAsync();
        await using var resolving = await replayer.BeginTransactionAsync();
        await using (var resolve = new NpgsqlCommand("update dead_letters set resolved_at = now(), resolution = 'replayed' where message_id = $1", replayer, resolving))
        {
            resolve.Parameters.Add(new NpgsqlParameter { Value = first });
            await resolve.ExecuteNonQueryAsync();
        }

        var second = Guid.NewGuid();
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = options.BootstrapServers }).Build())
            await producer.ProduceAsync(options.Topic, new Message<string, string>
            {
                Key = order.ToString(),
                Value = EventSerializer.Serialize(new OrderPaid(order, "pay-1", DateTimeOffset.UtcNow)),
                Headers = new Headers
                {
                    { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(second.ToString()) },
                    { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPaid)) },
                },
            });
        var consumer = new OrderEventsConsumer(options, projector, infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            // The consumer has decided (it parked the message) or waits for the replayer to finish.
            await EventuallyAsync(async () => await infra.CountAsync("select count(*) from dead_letters where message_id = $1", second) == 1
                || await infra.CountAsync("select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query like '%into dead_letters%'") == 1);
            await resolving.CommitAsync();

            // Nothing is open for the order any more, so nobody will replay it: its next message must not stay parked.
            await EventuallyAsync(async () => (await projector.GetAsync(order, default))?.Status == "Paid");
            Assert.Equal(0, await infra.CountAsync("select count(*) from dead_letters where entity_key = $1 and resolved_at is null", order.ToString()));
        }
        finally
        {
            await consumer.StopAsync(default);
            await infra.ExecuteAsync("update dead_letters set resolved_at = now() where resolved_at is null and entity_key = $1", order.ToString());
        }
    }

    /// <summary>This can happen after partitions are added to the topic: the order's next event goes to another partition.</summary>
    [Theory]
    [InlineData(nameof(OrderPaid), "Paid")]
    [InlineData(nameof(OrderCancelled), "Cancelled")]
    public async Task An_event_that_arrives_before_its_order_is_parked_and_a_replay_applies_both(string type, string status)
    {
        var options = infra.NewKafkaOptions();
        await KafkaTopics.EnsureAsync(options);
        var projector = new OrderSummaryProjector(infra.Db);
        var order = Guid.NewGuid();
        OrderEvent early = type == nameof(OrderPaid)
            ? new OrderPaid(order, "pay-1", DateTimeOffset.UtcNow)
            : new OrderCancelled(order, "changed my mind", DateTimeOffset.UtcNow);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = options.BootstrapServers }).Build())
            foreach (var (name, e) in new (string, OrderEvent)[] { (type, early), (nameof(OrderPlaced), new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow)) })
                await producer.ProduceAsync(options.Topic, new Message<string, string>
                {
                    Key = order.ToString(),
                    Value = EventSerializer.Serialize(e),
                    Headers = new Headers
                    {
                        { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
                        { MessageHeaders.Type, Encoding.UTF8.GetBytes(name) },
                    },
                });

        var consumer = new OrderEventsConsumer(options, projector, infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            await EventuallyAsync(async () => await infra.CountAsync("select count(*) from dead_letters where entity_key = $1 and resolved_at is null", order.ToString()) == 2);

            var result = await new DeadLetterReplayer(infra.Db, projector).ReplayAsync(order.ToString(), default);

            Assert.Equal(new ReplayResult(2, null, null), result);
            Assert.Equal(status, (await projector.GetAsync(order, default))?.Status);
        }
        finally
        {
            await consumer.StopAsync(default);
            await infra.ExecuteAsync("update dead_letters set resolved_at = now() where resolved_at is null and entity_key = $1", order.ToString());
        }
    }

    /// <summary>With the position you can find the message in the topic, and see what came before and after it.</summary>
    [Fact]
    public async Task A_parked_message_shows_where_it_is_in_Kafka()
    {
        var options = infra.NewKafkaOptions();
        await KafkaTopics.EnsureAsync(options);
        var projector = new OrderSummaryProjector(infra.Db);
        Guid order = Guid.NewGuid(), other = Guid.NewGuid();
        var positions = new List<(string?, int?, long?)>();
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = options.BootstrapServers }).Build())
            foreach (var (key, type, value) in new (Guid, string?, string)[]
            {
                (other, nameof(OrderPlaced), EventSerializer.Serialize(new OrderPlaced(other, "c-1", 10m, DateTimeOffset.UtcNow))), // not parked
                (order, nameof(OrderPlaced), "{ this is not json"),                                                                  // fails
                (order, nameof(OrderPaid), EventSerializer.Serialize(new OrderPaid(order, "pay-1", DateTimeOffset.UtcNow))),         // parked behind it
                (order, null, "{}"),                                                                                                 // cannot be identified
            })
            {
                var headers = new Headers { { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) } };
                if (type is not null) headers.Add(MessageHeaders.Type, Encoding.UTF8.GetBytes(type));
                var sent = await producer.ProduceAsync(new TopicPartition(options.Topic, 2), new Message<string, string> { Key = key.ToString(), Value = value, Headers = headers });
                positions.Add((sent.Topic, sent.Partition.Value, sent.Offset.Value));
            }

        var consumer = new OrderEventsConsumer(options, projector, infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            await EventuallyAsync(async () => await infra.CountAsync("select count(*) from dead_letters where entity_key = $1 and resolved_at is null", order.ToString()) == 3);
            var replayer = new DeadLetterReplayer(infra.Db, projector);

            var open = await replayer.ListOpenAsync(order.ToString(), default);
            Assert.Equal(positions.Skip(1), open.Select(m => (m.Topic, m.Partition, m.Offset)));

            var result = await replayer.ReplayAsync(order.ToString(), default);
            Assert.Equal((open[0].MessageId, $"{options.Topic}/2/1"), (result.StoppedAt, result.Position));
        }
        finally
        {
            await consumer.StopAsync(default);
            await infra.ExecuteAsync("update dead_letters set resolved_at = now() where resolved_at is null and entity_key = $1", order.ToString());
        }
    }

    private async Task<(Guid MessageId, string Payload)> ParkOrderPlacedAsync(Guid order)
    {
        var id = Guid.NewGuid();
        var payload = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow));
        await infra.ExecuteAsync("insert into dead_letters (message_id, type, payload, error, entity_key) values ($1, $2, $3, 'boom', $4)",
            id, nameof(OrderPlaced), payload, order.ToString());
        return (id, payload);
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in 30 s");
            await Task.Delay(100);
        }
    }
}
