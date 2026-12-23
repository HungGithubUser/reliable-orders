using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;

namespace Orders.Tests;

/// <summary>
/// Kafka never accepts a message over its size limit, however often the relay sends it. Such an event is refused before it
/// is committed; if a row still turns out too large (a topic with a lower limit, a row from another writer), only its own
/// order waits for it.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class OversizedEventTests(Infrastructure infra)
{
    [Fact]
    public async Task An_event_too_large_for_Kafka_is_refused_before_it_is_committed()
    {
        var id = Guid.NewGuid();
        var tooLarge = new OrderPlaced(id, new string('x', 1_200_000), 10m, DateTimeOffset.UtcNow);

        var error = await Record.ExceptionAsync(() => new EventStore(infra.Db).AppendAsync(id, 0, [tooLarge], default));
        await infra.ExecuteAsync("update outbox set published_at = now() where stream_id = $1", id); // don't leave it for other tests

        Assert.IsType<DomainException>(error);
        Assert.Equal(0, await infra.CountAsync("select count(*) from events where stream_id = $1", id));
        Assert.Equal(0, await infra.CountAsync("select count(*) from outbox where stream_id = $1", id));
    }

    public enum RefusedBy { Client, Broker }

    [Theory]
    [InlineData(RefusedBy.Client, false)]
    [InlineData(RefusedBy.Client, true)]
    [InlineData(RefusedBy.Broker, false)]
    [InlineData(RefusedBy.Broker, true)]
    public async Task A_row_that_Kafka_refuses_holds_back_only_its_own_order(RefusedBy refusedBy, bool pipelined)
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var options = infra.NewKafkaOptions();
        options.PipelinedPublish = pipelined;
        await CreateTopicAsync(options, maxMessageBytes: refusedBy == RefusedBy.Broker ? 10_000 : 1_048_588);

        Guid order = Guid.NewGuid(), other = Guid.NewGuid();
        var before = await InsertAsync(other, 10);
        var first = await InsertAsync(order, 10);
        var refused = await InsertAsync(order, refusedBy == RefusedBy.Broker ? 50_000 : 1_200_000);
        var next = await InsertAsync(order, 10);
        var after = await InsertAsync(other, 10);

        using var publisher = new KafkaPublisher(options);
        var log = new WarningCounter();
        var relay = new OutboxRelay(infra.Db, publisher, log);
        await relay.StartAsync(default);
        try
        {
            await WaitUntilPublishedAsync(after);
            Assert.Equal(0, log.Warnings); // parking a row does not make the next batch fail
            Assert.Equal(2, await infra.CountAsync("select count(*) from outbox where id in ($1, $2) and published_at is null", refused, next));
            var inTopic = ReadTopic(options);
            Assert.DoesNotContain(refused, inTopic);
            Assert.Equal([before, first, after], inTopic); // each once: rows confirmed before the refused one are not sent again
            Assert.DoesNotContain(next, inTopic); // it must not overtake the refused one

            // The operator shortens the payload (or raises the topic's limit) and releases the row: the order continues where it stopped.
            await infra.ExecuteAsync("update outbox set payload = '{}', parked_at = null where id = $1", refused);
            await WaitUntilPublishedAsync(next);
            inTopic = ReadTopic(options);
            Assert.True(inTopic.IndexOf(refused) >= 0 && inTopic.LastIndexOf(next) > inTopic.IndexOf(refused));
        }
        finally
        {
            await relay.StopAsync(default);
            await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        }
    }

    /// <summary>The broker refuses one partition's request, and that ends the producer: messages of the other partitions fail too,
    /// with other errors and often earlier in the batch. The relay must still find the refused row. Which error comes first
    /// depends on timing, so this runs several times.</summary>
    [Fact]
    public async Task With_many_partitions_a_pipelined_relay_still_finds_the_refused_row()
    {
        for (var attempt = 1; attempt <= 5; attempt++)
        {
            await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
            var options = infra.NewKafkaOptions();
            options.PipelinedPublish = true;
            await CreateTopicAsync(options, maxMessageBytes: 10_000, partitions: 12);

            var orders = Enumerable.Range(0, 20).Select(_ => Guid.NewGuid()).ToArray();
            var refused = await InsertAsync(orders[0], 50_000);
            for (var i = 1; i < 100; i++) await InsertAsync(orders[i % orders.Length], 5_000);
            const int heldBack = 5; // the refused row and the four later rows of its order

            using var publisher = new KafkaPublisher(options);
            var log = new WarningCounter();
            var relay = new OutboxRelay(infra.Db, publisher, log);
            await relay.StartAsync(default);
            try
            {
                var deadline = DateTime.UtcNow.AddSeconds(60);
                long left;
                while ((left = await infra.CountAsync("select count(*) from outbox where published_at is null")) != heldBack)
                {
                    Assert.True(DateTime.UtcNow < deadline, $"Attempt {attempt}: {left} rows unpublished after 60 s, expected {heldBack}; the relay failed {log.Warnings} times");
                    await Task.Delay(100);
                }
                Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where id = $1 and parked_at is not null", refused));
                Assert.Equal(0, log.Warnings); // no pass failed on the way
            }
            finally
            {
                await relay.StopAsync(default);
                await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
            }
        }
    }

    [Fact]
    public async Task Marking_a_parked_row_as_published_skips_it_and_releases_its_order()
    {
        var order = Guid.NewGuid();
        var refused = await InsertAsync(order, 10);
        var next = await InsertAsync(order, 10);
        await infra.ExecuteAsync("update outbox set parked_at = now() where id = $1", refused);
        await infra.ExecuteAsync("update outbox set published_at = now() where id = $1", refused); // the operator gives this event up

        var publisher = new SentIds();
        await new OutboxRelay(infra.Db, publisher, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(OutboxRelay.BatchSize, default);
        await infra.ExecuteAsync("update outbox set published_at = now() where id = $1", next); // don't leave it for other tests

        Assert.Contains(next, publisher.Ids);
        Assert.DoesNotContain(refused, publisher.Ids);
    }

    private sealed class SentIds : IMessagePublisher
    {
        public readonly List<Guid> Ids = [];
        public Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            Ids.Add(message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed class WarningCounter : ILogger<OutboxRelay>
    {
        private int _warnings;
        public int Warnings => Volatile.Read(ref _warnings);
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> formatter)
        {
            if (level == LogLevel.Warning) Interlocked.Increment(ref _warnings);
        }
    }

    private async Task<Guid> InsertAsync(Guid order, int size)
    {
        var id = Guid.NewGuid();
        await infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload) values ($1, $2, 'OrderNoted', to_jsonb($3))", id, order, new string('x', size));
        return id;
    }

    private async Task WaitUntilPublishedAsync(Guid id)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (await infra.CountAsync("select count(*) from outbox where id = $1 and published_at is not null", id) == 0)
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("The row behind the refused one was not published in 30 s");
            await Task.Delay(100);
        }
    }

    private static async Task CreateTopicAsync(KafkaOptions options, int maxMessageBytes, int partitions = 1)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification
        {
            Name = options.Topic, NumPartitions = partitions, ReplicationFactor = 1,
            Configs = new Dictionary<string, string> { ["max.message.bytes"] = maxMessageBytes.ToString() },
        }]);
    }

    private static List<Guid> ReadTopic(KafkaOptions options)
    {
        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers, GroupId = $"reader-{Guid.NewGuid():N}", EnablePartitionEof = true, EnableAutoCommit = false,
        }).Build();
        reader.Assign(new TopicPartitionOffset(options.Topic, 0, Offset.Beginning));
        var ids = new List<Guid>();
        while (reader.Consume(TimeSpan.FromSeconds(20)) is { } r && !r.IsPartitionEOF)
            ids.Add(Guid.Parse(MessageHeaders.Read(r.Message.Headers, MessageHeaders.MessageId)));
        return ids;
    }
}
