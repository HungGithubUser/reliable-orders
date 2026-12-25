namespace Orders.Api.Domain;

// Events are the source of truth. Each one is a fact that already happened.
public abstract record OrderEvent(Guid OrderId);

public sealed record OrderPlaced(Guid OrderId, string CustomerId, decimal Amount, DateTimeOffset At) : OrderEvent(OrderId);

public sealed record OrderPaid(Guid OrderId, string PaymentId, DateTimeOffset At) : OrderEvent(OrderId);

public sealed record OrderCancelled(Guid OrderId, string Reason, DateTimeOffset At) : OrderEvent(OrderId);

public enum OrderStatus { None, Placed, Paid, Cancelled }

// Current state is a left fold over the events of one stream.
public sealed record OrderState(OrderStatus Status, string? CustomerId, decimal Amount, string? PaymentId = null)
{
    public static readonly OrderState Initial = new(OrderStatus.None, null, 0m);

    public OrderState Apply(OrderEvent e) => e switch
    {
        OrderPlaced p => this with { Status = OrderStatus.Placed, CustomerId = p.CustomerId, Amount = p.Amount },
        OrderPaid p => this with { Status = OrderStatus.Paid, PaymentId = p.PaymentId },
        OrderCancelled => this with { Status = OrderStatus.Cancelled },
        _ => this,
    };
}

// Decisions are pure functions: state + command -> new events (or an error).
// Repeating a command that already succeeded returns no events, so client retries are safe.
public static class OrderDecider
{
    public static OrderEvent[] Place(OrderState s, Guid id, string customerId, decimal amount, DateTimeOffset now)
    {
        if (s.Status != OrderStatus.None)
        {
            return s.CustomerId == customerId && s.Amount == amount
                ? []
                : throw new DomainException($"Order {id} already exists with different data");
        }

        if (string.IsNullOrWhiteSpace(customerId)) throw new DomainException("Customer is required");
        if (amount <= 0) throw new DomainException("Amount must be positive");
        return [new OrderPlaced(id, customerId, amount, now)];
    }

    public static OrderEvent[] Pay(OrderState s, Guid id, string paymentId, DateTimeOffset now) => s.Status switch
    {
        _ when string.IsNullOrWhiteSpace(paymentId) => throw new DomainException("Payment id is required"),
        OrderStatus.Placed => [new OrderPaid(id, paymentId, now)],
        OrderStatus.Paid when s.PaymentId == paymentId => [],
        OrderStatus.Paid => throw new DomainException($"Order {id} is already paid with another payment"),
        _ => throw new DomainException($"Cannot pay an order that is {s.Status}"),
    };

    public static OrderEvent[] Cancel(OrderState s, Guid id, string reason, DateTimeOffset now) => s.Status switch
    {
        OrderStatus.Placed => [new OrderCancelled(id, reason, now)],
        OrderStatus.Cancelled => [],
        OrderStatus.Paid => throw new DomainException("A paid order needs a refund, not a cancellation"),
        _ => throw new DomainException($"Order {id} does not exist"),
    };
}

public sealed class DomainException(string message) : Exception(message);
