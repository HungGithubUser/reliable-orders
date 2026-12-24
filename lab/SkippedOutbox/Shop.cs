using System.ComponentModel.DataAnnotations.Schema;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// The small application under test: an order, the event that must go with it, and the parts that can publish it.
public sealed record PlaceOrder(Guid Id, bool Fail);

public sealed record OrderPlaced(Guid Id);

public sealed class Order
{
    public Guid Id { get; set; }

    // Set when EventInterceptor, and not the code that saves the order, should publish OrderPlaced.
    [NotMapped] public bool RaiseEvent { get; set; }
}

public sealed class ShopDb(DbContextOptions<ShopDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddInboxStateEntity();
        modelBuilder.AddOutboxMessageEntity();
        modelBuilder.AddOutboxStateEntity();
    }
}

public sealed class Invoice
{
    public Guid Id { get; set; }
}

// A second module in the same process, with its own outbox tables.
public sealed class BillingDb(DbContextOptions<BillingDb> options) : DbContext(options)
{
    public DbSet<Invoice> Invoices => Set<Invoice>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.HasDefaultSchema("billing");
        modelBuilder.AddInboxStateEntity();
        modelBuilder.AddOutboxMessageEntity();
        modelBuilder.AddOutboxStateEntity();
    }
}

public interface ISecondBus : IBus;

// Publishes with the scoped IPublishEndpoint. A failure comes after the publish and before the save.
public sealed class PlaceOrderConsumer(ShopDb db, IPublishEndpoint publish) : IConsumer<PlaceOrder>
{
    public async Task Consume(ConsumeContext<PlaceOrder> context)
    {
        db.Orders.Add(new Order { Id = context.Message.Id });
        await publish.Publish(new OrderPlaced(context.Message.Id));
        if (context.Message.Fail) throw new InvalidOperationException("planned failure");
        await db.SaveChangesAsync();
    }
}

// The billing module's consumer: the same steps, in its own DbContext.
public sealed class BillOrderConsumer(BillingDb db, IPublishEndpoint publish) : IConsumer<PlaceOrder>
{
    public async Task Consume(ConsumeContext<PlaceOrder> context)
    {
        db.Invoices.Add(new Invoice { Id = context.Message.Id });
        await publish.Publish(new OrderPlaced(context.Message.Id));
        await db.SaveChangesAsync();
    }
}

// PlaceOrderConsumer with IBus.
public sealed class PlaceOrderWithBusConsumer(ShopDb db, IBus bus) : IConsumer<PlaceOrder>
{
    public async Task Consume(ConsumeContext<PlaceOrder> context)
    {
        db.Orders.Add(new Order { Id = context.Message.Id });
        await bus.Publish(new OrderPlaced(context.Message.Id));
        if (context.Message.Fail) throw new InvalidOperationException("planned failure");
        await db.SaveChangesAsync();
    }
}

// Publishes nothing itself: EventInterceptor does, during the save. A failure comes after the save.
public sealed class PlaceOrderWithEventConsumer(ShopDb db) : IConsumer<PlaceOrder>
{
    public async Task Consume(ConsumeContext<PlaceOrder> context)
    {
        db.Orders.Add(new Order { Id = context.Message.Id, RaiseEvent = true });
        await db.SaveChangesAsync();
        if (context.Message.Fail) throw new InvalidOperationException("planned failure");
    }
}

// As in MassTransit issue 5829: taking IPublishEndpoint in the constructor is enough, it does not have to be used.
public sealed class AuditFilter<T>(IPublishEndpoint publish) : IFilter<ConsumeContext<T>> where T : class
{
    readonly IPublishEndpoint _publish = publish;

    public Task Send(ConsumeContext<T> context, IPipe<ConsumeContext<T>> next) => next.Send(context);

    public void Probe(ProbeContext context) => context.CreateFilterScope("audit").Add("endpoint", _publish.GetType().Name);
}

public enum TakeEndpoint
{
    WhenThereIsAnEvent, // from the DbContext's own scope
    OnEverySave,        // the same scope, but also on saves without an event
    FromNewScope,
}

// Publishes OrderPlaced for new orders, just before they are saved.
public sealed class EventInterceptor(IServiceProvider scope, TakeEndpoint take) : SaveChangesInterceptor
{
    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData e, InterceptionResult<int> result, CancellationToken ct = default)
    {
        // With the outbox on the endpoint, the first save of a consumer is MassTransit's own, for its inbox row.
        if (take == TakeEndpoint.OnEverySave) scope.GetRequiredService<IPublishEndpoint>();

        var orders = e.Context!.ChangeTracker.Entries<Order>().Select(x => x.Entity).Where(o => o.RaiseEvent).ToList();
        foreach (var order in orders)
        {
            order.RaiseEvent = false;
            await using var newScope = take == TakeEndpoint.FromNewScope ? scope.CreateAsyncScope() : (AsyncServiceScope?)null;
            var services = newScope?.ServiceProvider ?? scope;
            await services.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(order.Id), ct);
        }
        return result;
    }
}
