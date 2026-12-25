using Orders.Api.Domain;
using Orders.Api.Infrastructure;

namespace Orders.Api.Application;

public sealed class OrderCommands(EventStore store, TimeProvider clock)
{
    private const int MaxAttempts = 3;

    public Task PlaceAsync(Guid id, string customerId, decimal amount, CancellationToken ct) =>
        HandleAsync(id, s => OrderDecider.Place(s, id, customerId, amount, clock.GetUtcNow()), ct);

    public Task PayAsync(Guid id, string paymentId, CancellationToken ct) =>
        HandleAsync(id, s => OrderDecider.Pay(s, id, paymentId, clock.GetUtcNow()), ct);

    public Task CancelAsync(Guid id, string reason, CancellationToken ct) =>
        HandleAsync(id, s => OrderDecider.Cancel(s, id, reason, clock.GetUtcNow()), ct);

    // Load -> decide -> append with the version we loaded. If someone else appended in between,
    // reload and decide again on the fresh state instead of overwriting their change.
    private async Task HandleAsync(Guid id, Func<OrderState, OrderEvent[]> decide, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            var (state, version) = await store.LoadAsync(id, ct);
            var events = decide(state);
            try
            {
                await store.AppendAsync(id, version, events, ct);
                return;
            }
            catch (ConcurrencyException) when (attempt < MaxAttempts)
            {
                // retry on fresh state
            }
        }
    }
}
