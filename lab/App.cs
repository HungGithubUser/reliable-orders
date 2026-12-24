using JasperFx;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;

public record OrderPlaced(Guid Id);
public class Order { public Guid Id { get; set; } public DateTimeOffset PlacedAt { get; set; } }
public class OrdersDb(DbContextOptions<OrdersDb> o) : DbContext(o) { public DbSet<Order> Orders => Set<Order>(); }

#if HANDLER
public record PlaceOrder(Guid Id);
public static class PlaceOrderHandler
{
    public static async Task Handle(PlaceOrder cmd, OrdersDb db, IMessageContext bus)
    {
        db.Orders.Add(new Order { Id = cmd.Id, PlacedAt = DateTimeOffset.UtcNow });
        await bus.PublishAsync(new OrderPlaced(cmd.Id));
    }
}
#endif

public static class App
{
    // The program a reader would have: a console host, the printed set-up, one request.
    public static async Task Main(string[] args)
    {
        var (mode, postgres, amqp) = (args[0], args[1], args[2]);
        var builder = Host.CreateApplicationBuilder();
        if (mode == "printed") Printed(builder, postgres, amqp);
        else WithMiddleware(builder, postgres, amqp, call: mode == "handler-call");

        using var host = builder.Build();
        await host.StartAsync();
        Console.WriteLine("STARTED");
        var id = Guid.NewGuid();
        using (var scope = host.Services.CreateScope())
        {
            if (mode == "printed") await Request(scope, id);
#if HANDLER
            else await scope.ServiceProvider.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(id));
#endif
        }
        Console.WriteLine("REQUEST DONE");
        await Task.Delay(8000);
        await host.StopAsync();
        Console.WriteLine("STOPPED");
    }

    static void Printed(HostApplicationBuilder builder, string postgres, string amqp)
    {
// >>> printed: wolverine 1
builder.UseWolverine(opts =>
{
    opts.UseRabbitMq(new Uri(amqp))
        .AutoProvision()    // creates the queue at startup if it is missing
        .ConfigureChannelCreation(o =>
        {
            o.PublisherConfirmationsEnabled = true;           // default: false
            o.PublisherConfirmationTrackingEnabled = true;    // default: false
        });
    opts.PublishMessage<OrderPlaced>().ToRabbitQueue("orders-placed");

    opts.PersistMessagesWithPostgresql(postgres, "wolverine");
    opts.Policies.UseDurableOutboxOnAllSendingEndpoints();
    opts.Services.AddDbContextWithWolverineIntegration<OrdersDb>(
        x => x.UseNpgsql(postgres), "wolverine");
});
// <<<
    }

    static async Task Request(IServiceScope scope, Guid id)
    {
// >>> printed: wolverine 2

// one request
var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<OrdersDb>>();
outbox.DbContext.Orders.Add(new Order { Id = id, PlacedAt = DateTimeOffset.UtcNow });
await outbox.PublishAsync(new OrderPlaced(id));
await outbox.SaveChangesAndFlushMessagesAsync();
// <<<
    }

    // The same lines as printed, plus the two middleware lines from "What to do", and optionally the call.
    static void WithMiddleware(HostApplicationBuilder builder, string postgres, string amqp, bool call)
    {
// >>> printed: wolverine 1
builder.UseWolverine(opts =>
{
    opts.UseRabbitMq(new Uri(amqp))
        .AutoProvision()    // creates the queue at startup if it is missing
        .ConfigureChannelCreation(o =>
        {
            o.PublisherConfirmationsEnabled = true;           // default: false
            o.PublisherConfirmationTrackingEnabled = true;    // default: false
        });
    opts.PublishMessage<OrderPlaced>().ToRabbitQueue("orders-placed");

    opts.PersistMessagesWithPostgresql(postgres, "wolverine");
    opts.Policies.UseDurableOutboxOnAllSendingEndpoints();
    opts.Services.AddDbContextWithWolverineIntegration<OrdersDb>(
        x => x.UseNpgsql(postgres), "wolverine");
// <<<
#if RC
    if (call) opts.UseRuntimeCompilation();
#endif
    opts.UseEntityFrameworkCoreTransactions();
    opts.Policies.AutoApplyTransactions();
});
    }
}
