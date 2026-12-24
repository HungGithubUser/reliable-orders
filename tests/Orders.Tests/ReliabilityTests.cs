using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class ReliabilityTests(Infrastructure infra)
{
    private static OrderPlaced Placed(Guid id) => new(id, "c-1", 10m, DateTimeOffset.UtcNow);

    [Fact]
    public async Task Two_writers_on_the_same_version_cannot_both_win()
    {
        var store = new EventStore(infra.Db);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, [Placed(id)], default);

        await store.AppendAsync(id, 1, [new OrderPaid(id, "pay-1", DateTimeOffset.UtcNow)], default);
        await Assert.ThrowsAsync<ConcurrencyException>(() =>
            store.AppendAsync(id, 1, [new OrderCancelled(id, "too late", DateTimeOffset.UtcNow)], default));

        var (state, version) = await store.LoadAsync(id, default);
        Assert.Equal(OrderStatus.Paid, state.Status);
        Assert.Equal(2, version);
    }

    [Fact]
    public async Task A_rejected_append_leaves_no_outbox_message_behind()
    {
        var store = new EventStore(infra.Db);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, [Placed(id)], default);

        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(id, 0, [Placed(id)], default));

        Assert.Equal(1, await infra.CountAsync("select count(*) from events where stream_id = $1", id));
        Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where stream_id = $1", id));
    }

    [Fact]
    public async Task Relay_marks_messages_only_after_they_were_published()
    {
        await DrainOutboxAsync();
        var id = Guid.NewGuid();
        await new EventStore(infra.Db).AppendAsync(id, 0, [Placed(id)], default);

        var broken = new FakePublisher { FailWith = new InvalidOperationException("broker down") };
        var relay = new OutboxRelay(infra.Db, broken, NullLogger<OutboxRelay>.Instance);
        await Assert.ThrowsAsync<InvalidOperationException>(() => relay.PublishBatchAsync(100, default));
        Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where stream_id = $1 and published_at is null", id));

        var healthy = new FakePublisher();
        await new OutboxRelay(infra.Db, healthy, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(100, default);
        Assert.Contains(healthy.Published, m => m.StreamId == id);
        Assert.Equal(0, await infra.CountAsync("select count(*) from outbox where stream_id = $1 and published_at is null", id));
    }

    [Fact]
    public async Task Projector_applies_a_redelivered_message_only_once()
    {
        var projector = new OrderSummaryProjector(infra.Db);
        var id = Guid.NewGuid();
        var messageId = Guid.NewGuid();
        var paid = new OrderPaid(id, "pay-1", DateTimeOffset.UtcNow);

        Assert.True(await projector.HandleAsync(Guid.NewGuid(), nameof(OrderPlaced), EventSerializer.Serialize(Placed(id)), default));
        Assert.True(await projector.HandleAsync(messageId, nameof(OrderPaid), EventSerializer.Serialize(paid), default));
        Assert.False(await projector.HandleAsync(messageId, nameof(OrderPaid), EventSerializer.Serialize(paid), default));

        Assert.Equal("Paid", (await projector.GetAsync(id, default))!.Status);
        Assert.Equal(1, await infra.CountAsync("select count(*) from processed_messages where message_id = $1", messageId));
    }

    [Theory]
    [InlineData(nameof(OrderPaid))]
    [InlineData(nameof(OrderCancelled))]
    public async Task Projector_refuses_an_event_for_an_order_it_has_not_seen_instead_of_losing_it(string type)
    {
        var id = Guid.NewGuid();
        var messageId = Guid.NewGuid();
        OrderEvent early = type == nameof(OrderPaid)
            ? new OrderPaid(id, "pay-1", DateTimeOffset.UtcNow)
            : new OrderCancelled(id, "changed my mind", DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<OrderNotInReadModelException>(() =>
            new OrderSummaryProjector(infra.Db).HandleAsync(messageId, type, EventSerializer.Serialize(early), default));

        // Not recorded as processed: it can still be applied once OrderPlaced is there.
        Assert.Equal(0, await infra.CountAsync("select count(*) from processed_messages where message_id = $1", messageId));
    }

    private async Task DrainOutboxAsync()
    {
        await using var cmd = infra.Db.CreateCommand("update outbox set published_at = now() where published_at is null");
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed class FakePublisher : IMessagePublisher
    {
        public Exception? FailWith { get; init; }
        public List<OutboxMessage> Published { get; } = [];

        public Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            if (FailWith is not null) throw FailWith;
            Published.Add(message);
            return Task.CompletedTask;
        }
    }
}
