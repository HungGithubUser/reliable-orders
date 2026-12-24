using Orders.Api.Domain;

namespace Orders.Tests;

public class DeciderTests
{
    private static readonly Guid Id = Guid.NewGuid();
    private static readonly DateTimeOffset Now = DateTimeOffset.UtcNow;

    private static OrderState Given(params OrderEvent[] history) =>
        history.Aggregate(OrderState.Initial, (s, e) => s.Apply(e));

    [Fact]
    public void Placing_a_new_order_emits_OrderPlaced()
    {
        var events = OrderDecider.Place(Given(), Id, "c-1", 25m, Now);
        Assert.Equal(new OrderPlaced(Id, "c-1", 25m, Now), Assert.Single(events));
    }

    [Fact]
    public void Placing_the_same_order_again_is_a_no_op_so_client_retries_are_safe()
    {
        var events = OrderDecider.Place(Given(new OrderPlaced(Id, "c-1", 25m, Now)), Id, "c-1", 25m, Now);
        Assert.Empty(events);
    }

    [Fact]
    public void Reusing_an_order_id_with_different_data_is_rejected()
    {
        Assert.Throws<DomainException>(() => OrderDecider.Place(Given(new OrderPlaced(Id, "c-1", 25m, Now)), Id, "c-2", 99m, Now));
    }

    [Fact]
    public void Paying_twice_does_not_charge_twice()
    {
        var history = Given(new OrderPlaced(Id, "c-1", 25m, Now), new OrderPaid(Id, "pay-1", Now));
        Assert.Empty(OrderDecider.Pay(history, Id, "pay-1", Now));
    }

    [Fact]
    public void A_second_payment_with_another_id_is_rejected_not_silently_dropped()
    {
        var history = Given(new OrderPlaced(Id, "c-1", 25m, Now), new OrderPaid(Id, "pay-1", Now));
        Assert.Throws<DomainException>(() => OrderDecider.Pay(history, Id, "pay-2", Now));
    }

    [Fact]
    public void A_paid_order_cannot_be_cancelled()
    {
        var history = Given(new OrderPlaced(Id, "c-1", 25m, Now), new OrderPaid(Id, "pay-1", Now));
        Assert.Throws<DomainException>(() => OrderDecider.Cancel(history, Id, "changed my mind", Now));
    }
}
