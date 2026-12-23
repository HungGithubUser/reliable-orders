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

    private async Task<(Guid MessageId, string Payload)> ParkOrderPlacedAsync(Guid order)
    {
        var id = Guid.NewGuid();
        var payload = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow));
        await infra.ExecuteAsync("insert into dead_letters (message_id, type, payload, error, entity_key) values ($1, $2, $3, 'boom', $4)",
            id, nameof(OrderPlaced), payload, order.ToString());
        return (id, payload);
    }
}
