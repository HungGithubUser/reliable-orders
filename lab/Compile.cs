using MassTransit;

namespace Shop;

class RelayRow { public Guid MessageId; public DateTime? PublishedAt; }
class Relay(IBus bus)
{
    async Task Send(ShipOrder message, RelayRow row, CancellationToken stoppingToken)
    {
// >>> printed: masstransit-rabbitmq-publish 1
// row.MessageId was stored with the outbox row, so every attempt sends the same id
using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
deadline.CancelAfter(TimeSpan.FromSeconds(10));
try
{
    await bus.Publish(message, ctx => ctx.MessageId = row.MessageId, deadline.Token);
    row.PublishedAt = DateTime.UtcNow;    // confirmed (also if no queue was bound); save this
}
catch (OperationCanceledException)
{
    // unknown, not failed: leave the row unpublished, do not count an attempt, send it again later
}
// <<<
    }
}
class Redelivery
{
    void Configure(IRabbitMqReceiveEndpointConfigurator e)
    {
// >>> printed: masstransit-poison 2
// needs the delayed-exchange plugin on every node; without it the endpoint stalls
e.UseDelayedRedelivery(r =>
{
    r.Intervals(TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(10));
    r.Ignore<ArgumentException>();                                        // repeat it here, or it is still redelivered
});
e.UseMessageRetry(r =>
{
    r.Interval(3, TimeSpan.FromSeconds(1));
    r.Ignore<ArgumentException>();
});
// <<<
    }
}
