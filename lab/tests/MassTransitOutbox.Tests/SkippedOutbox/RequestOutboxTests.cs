using MassTransit;
using MassTransit.DependencyInjection;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// Outside a consumer (a web request, a background job) the bus outbox works when IPublishEndpoint and the DbContext
// come from the same scope, and the publish comes before the save. Then the order and its message are saved together or
// not at all. The other set-ups here compile and do not throw, but lose the message or send it after a rollback.
// Each row: how the transaction ends, orders in the database, messages that reached RabbitMQ.
[Collection(nameof(ShopCollection))]
public sealed class RequestOutboxTests(ShopFixture shop)
{
    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Correct_IPublishEndpoint_from_the_same_scope(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox());
        var id = await app.PlaceOrderAsync(end, PublishInSameScope);
        await app.AssertAsync(id, end, orders, messages, savedTogether: true);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Correct_interceptor_that_uses_the_same_scope(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox(TakeEndpoint.WhenThereIsAnEvent));
        var id = await app.PlaceOrderAsync(end);
        await app.AssertAsync(id, end, orders, messages, savedTogether: true);
    }

    // Works on 8.5.13, but MassTransit's maintainer calls two AddEntityFrameworkOutbox registrations unsupported (issue 6152).
    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Two_outboxes_work_with_the_bus_outbox_on_this_one_only(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(TwoOutboxes(x =>
        {
            x.AddOutbox<ShopDb>();
            x.AddOutbox<BillingDb>(useBusOutbox: false);
        }));
        var id = await app.PlaceOrderAsync(end, PublishInSameScope);
        await app.AssertAsync(id, end, orders, messages, savedTogether: true);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Two_bus_outboxes_work_for_the_DbContext_registered_last(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(TwoOutboxes(x =>
        {
            x.AddOutbox<BillingDb>();
            x.AddOutbox<ShopDb>();
        }));
        var id = await app.PlaceOrderAsync(end, PublishInSameScope);
        await app.AssertAsync(id, end, orders, messages, savedTogether: true);
    }

    [Theory]
    [InlineData(End.Commit, 1, 0)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Two_bus_outboxes_lose_the_message_of_the_DbContext_registered_first(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(TwoOutboxes(x =>
        {
            x.AddOutbox<ShopDb>();
            x.AddOutbox<BillingDb>();
        }));
        var id = await app.PlaceOrderAsync(end, PublishInSameScope);
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 0)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task IPublishEndpoint_from_a_new_scope_loses_the_message(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox());
        var id = await app.PlaceOrderAsync(end, async (services, message) =>
        {
            await using var newScope = services.CreateAsyncScope();
            await newScope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(message);
        });
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 1)]
    public async Task New_scope_that_saves_its_own_DbContext_sends_the_message_after_a_rollback(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox());
        var id = await app.PlaceOrderAsync(end, async (services, message) =>
        {
            await using var newScope = services.CreateAsyncScope();
            await newScope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(message);
            await newScope.ServiceProvider.GetRequiredService<ShopDb>().SaveChangesAsync();
        });
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 0)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Interceptor_that_creates_a_new_scope_loses_the_message(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox(TakeEndpoint.FromNewScope));
        var id = await app.PlaceOrderAsync(end);
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 0)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task DbContext_from_IDbContextFactory_loses_the_message(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync((services, servers) =>
        {
            services.AddDbContextFactory<ShopDb>(o => o.UseNpgsql(servers.Postgres));
            AddMassTransitWithOutbox(services, servers);
        });
        var id = Guid.NewGuid();
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var factory = scope.ServiceProvider.GetRequiredService<IDbContextFactory<ShopDb>>();
            await using var db = await factory.CreateDbContextAsync();
            await using var transaction = await db.Database.BeginTransactionAsync();
            db.Orders.Add(new Order { Id = id });
            await PublishInSameScope(scope.ServiceProvider, new OrderPlaced(id));
            await db.SaveChangesAsync();
            await transaction.EndAsync(end);
        }
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 0)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task Save_then_publish_then_commit_loses_the_message(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox());
        var id = Guid.NewGuid();
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            db.Orders.Add(new Order { Id = id });
            await db.SaveChangesAsync();
            await PublishInSameScope(scope.ServiceProvider, new OrderPlaced(id));
            await transaction.EndAsync(end);
        }
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 1)]
    public async Task IBus_sends_the_message_after_a_rollback(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(OneOutbox());
        var id = await app.PlaceOrderAsync(end, (services, message) => services.GetRequiredService<IBus>().Publish(message));
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 1)]
    public async Task Second_bus_with_its_own_outbox_sends_the_message_after_a_rollback(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync((services, servers) =>
        {
            OneOutbox()(services, servers);
            services.AddMassTransit<ISecondBus>(x =>
            {
                x.AddOutbox<ShopDb>();
                x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
            });
        });
        var id = await app.PlaceOrderAsync(end, (services, message) =>
            services.GetRequiredService<Bind<ISecondBus, IPublishEndpoint>>().Value.Publish(message));
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    static Task PublishInSameScope(IServiceProvider services, OrderPlaced message) =>
        services.GetRequiredService<IPublishEndpoint>().Publish(message);

    static Action<IServiceCollection, Servers> OneOutbox(TakeEndpoint? events = null) => (services, servers) =>
    {
        services.AddShopDb(servers, events);
        AddMassTransitWithOutbox(services, servers);
    };

    static void AddMassTransitWithOutbox(IServiceCollection services, Servers servers) => services.AddMassTransit(x =>
    {
        x.AddOutbox<ShopDb>();
        x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
    });

    static Action<IServiceCollection, Servers> TwoOutboxes(Action<IBusRegistrationConfigurator> addOutboxes) => (services, servers) =>
    {
        services.AddShopDb(servers);
        services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
        services.AddMassTransit(x =>
        {
            addOutboxes(x);
            x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
        });
    };
}
