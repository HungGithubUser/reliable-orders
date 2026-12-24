using MassTransit;
using MassTransitOutbox.Tests.SkippedOutbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

namespace Probe;

public sealed class BillingConsumer(IPublishEndpoint publish) : IConsumer<PlaceOrder>
{
    public Task Consume(ConsumeContext<PlaceOrder> context) => publish.Publish(new OrderPlaced(context.Message.Id));
}

// Two modules with their own schema, each with a consumer outbox; the billing consumer runs first.
[Collection(nameof(ShopCollection))]
public sealed class SchemaCacheProbe(ShopFixture shop, ITestOutputHelper output)
{
    [Fact] public Task CachingDefault() => Run(true);
    [Fact] public Task CachingOff() => Run(false);

    async Task Run(bool caching)
    {
        await using var app = await shop.StartAsync((services, servers) =>
        {
            services.AddShopDb(servers);
            services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
            services.AddMassTransit(x =>
            {
                x.AddConsumer<PlaceOrderConsumer>();
                x.AddConsumer<BillingConsumer>();
                x.AddEntityFrameworkOutbox<BillingDb>(o => o.UsePostgres(caching));
                x.AddEntityFrameworkOutbox<ShopDb>(o => { o.UsePostgres(caching); o.UseBusOutbox(); });
                x.UsingRabbitMq((context, cfg) =>
                {
                    cfg.Host(servers.RabbitMq);
                    cfg.ReceiveEndpoint("billing-" + caching, e => { e.UseEntityFrameworkOutbox<BillingDb>(context); e.ConfigureConsumer<BillingConsumer>(context); });
                    cfg.ReceiveEndpoint("place-order", e => { e.UseEntityFrameworkOutbox<ShopDb>(context); e.ConfigureConsumer<PlaceOrderConsumer>(context); });
                });
            });
        });
        var bus = app.Services.GetRequiredService<IBus>();
        var first = Guid.NewGuid();
        await (await bus.GetSendEndpoint(new Uri("queue:billing-" + caching))).Send(new PlaceOrder(first, false));
        await Task.Delay(5000);
        var second = Guid.NewGuid();
        await (await bus.GetSendEndpoint(new Uri("queue:place-order"))).Send(new PlaceOrder(second, false));
        await Task.Delay(10000);
        await using var scope = app.Services.CreateAsyncScope();
        var orders = await scope.ServiceProvider.GetRequiredService<ShopDb>().Orders.CountAsync();
        output.WriteLine($"PROBE caching={caching}: billing messages {shop.OrderPlacedCount.GetValueOrDefault(first)}, orders {orders}, order messages {shop.OrderPlacedCount.GetValueOrDefault(second)}, failed {shop.FailedCommands.ContainsKey(second)}");
    }
}
