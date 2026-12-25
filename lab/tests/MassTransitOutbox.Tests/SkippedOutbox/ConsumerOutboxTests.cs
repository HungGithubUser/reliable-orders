using System.Collections.Concurrent;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// UseBusOutbox does not cover consumers. Each receive endpoint that publishes needs UseEntityFrameworkOutbox, and the
// message must be published by a consumer class with the scoped IPublishEndpoint (or its ConsumeContext).
// The bus outbox is on in every test here. In the Rollback rows the consumer throws on all three attempts, and without
// the endpoint's outbox every attempt sends a message for an order that was never saved.
// Each row: how the consumer ends, orders in the database, messages that reached RabbitMQ.
[Collection(nameof(ShopCollection))]
public sealed class ConsumerOutboxTests(ShopFixture shop)
{
    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public Task Correct_outbox_on_the_endpoint(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: true, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
        }));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public Task Correct_outbox_configured_after_the_consumer(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: true, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            Retry(endpoint);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
            endpoint.UseEntityFrameworkOutbox<ShopDb>(context);
        }));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public Task Correct_interceptor_that_takes_the_endpoint_only_for_an_event(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: true, WithConsumer<PlaceOrderWithEventConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.ConfigureConsumer<PlaceOrderWithEventConsumer>(context);
        }, TakeEndpoint.WhenThereIsAnEvent));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public Task Correct_scoped_filter_on_the_endpoint_after_the_outbox(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: true, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.UseConsumeFilter(typeof(AuditFilter<>), context);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
        }));

    // Works on 8.5.13, but MassTransit's maintainer calls two AddEntityFrameworkOutbox registrations unsupported (issue 6152).
    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public Task Endpoint_outbox_works_with_the_bus_outbox_on_another_DbContext(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: true, (services, servers) =>
        {
            services.AddShopDb(servers);
            services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
            services.AddMassTransit(x =>
            {
                x.AddConsumer<PlaceOrderConsumer>();
                x.AddOutbox<BillingDb>();
                x.AddOutbox<ShopDb>(useBusOutbox: false);
                x.UsingRabbitMq((context, cfg) =>
                {
                    cfg.Host(servers.RabbitMq);
                    cfg.ReceiveEndpoint("place-order", endpoint =>
                    {
                        RetryThenOutbox(endpoint, context);
                        endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
                    });
                });
            });
        });

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public Task Endpoint_without_the_outbox_sends_a_message_per_attempt(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            Retry(endpoint);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
        }));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public async Task ConfigureEndpointsCallback_does_not_reach_a_ReceiveEndpoint_written_by_hand(End end, int orders, int messages)
    {
        var reached = new ConcurrentQueue<string>();
        await RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            Retry(endpoint);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
        }, configureBus: x =>
        {
            x.AddConsumer<PlaceOrderWithBusConsumer>(); // no ReceiveEndpoint: ConfigureEndpoints creates one
            x.AddConfigureEndpointsCallback((context, name, endpoint) =>
            {
                reached.Enqueue(name);
                endpoint.UseEntityFrameworkOutbox<ShopDb>(context);
            });
        }));
        Assert.Equal(["PlaceOrderWithBus"], reached); // and not "place-order"
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public Task Handler_ignores_the_endpoint_outbox(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.Handler<PlaceOrder>(async message =>
            {
                await using var scope = context.CreateAsyncScope();
                var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
                db.Orders.Add(new Order { Id = message.Message.Id });
                await message.Publish(new OrderPlaced(message.Message.Id));
                if (message.Message.Fail) throw new InvalidOperationException("planned failure");
                await db.SaveChangesAsync();
            });
        }));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public Task IBus_in_a_consumer_ignores_the_endpoint_outbox(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderWithBusConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.ConfigureConsumer<PlaceOrderWithBusConsumer>(context);
        }));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public Task Scoped_filter_on_the_bus_takes_the_endpoint_before_the_outbox_starts(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.ConfigureConsumer<PlaceOrderConsumer>(context);
        }, configureRabbitMq: (context, cfg) => cfg.UseConsumeFilter(typeof(AuditFilter<>), context)));

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 3)]
    public Task Interceptor_that_takes_the_endpoint_on_every_save_is_before_the_outbox_too(End end, int orders, int messages) =>
        RunAsync(end, orders, messages, savedTogether: false, WithConsumer<PlaceOrderWithEventConsumer>((endpoint, context) =>
        {
            RetryThenOutbox(endpoint, context);
            endpoint.ConfigureConsumer<PlaceOrderWithEventConsumer>(context);
        }, TakeEndpoint.OnEverySave));

    async Task RunAsync(End end, int orders, int messages, bool savedTogether, Action<IServiceCollection, Servers> register)
    {
        await using var app = await shop.StartAsync(register);
        var id = await app.SendPlaceOrderAsync(end);
        await app.AssertAsync(id, end, orders, messages, savedTogether);
    }

    static void Retry(IReceiveEndpointConfigurator endpoint) => endpoint.UseMessageRetry(r => r.Immediate(2)); // three attempts

    static void RetryThenOutbox(IReceiveEndpointConfigurator endpoint, IRegistrationContext context)
    {
        Retry(endpoint);
        endpoint.UseEntityFrameworkOutbox<ShopDb>(context);
    }

    static Action<IServiceCollection, Servers> WithConsumer<TConsumer>(
        Action<IReceiveEndpointConfigurator, IBusRegistrationContext> configureEndpoint,
        TakeEndpoint? events = null,
        Action<IBusRegistrationConfigurator>? configureBus = null,
        Action<IBusRegistrationContext, IRabbitMqBusFactoryConfigurator>? configureRabbitMq = null)
        where TConsumer : class, IConsumer => (services, servers) =>
    {
        services.AddShopDb(servers, events);
        services.AddMassTransit(x =>
        {
            x.AddConsumer<TConsumer>();
            x.AddOutbox<ShopDb>();
            configureBus?.Invoke(x);
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(servers.RabbitMq);
                configureRabbitMq?.Invoke(context, cfg);
                cfg.ReceiveEndpoint("place-order", endpoint => configureEndpoint(endpoint, context));
                cfg.ConfigureEndpoints(context); // for consumers without a ReceiveEndpoint
            });
        });
    };
}
