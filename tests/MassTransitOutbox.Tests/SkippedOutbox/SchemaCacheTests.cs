using System.Text;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// MassTransit keeps the schema and table of InboxState and OutboxState in a static cache, by entity type and not by
// DbContext. So the tests that fill it must not run beside other tests.
[CollectionDefinition(nameof(SchemaCacheCollection), DisableParallelization = true)]
public sealed class SchemaCacheCollection : ICollectionFixture<ShopFixture>;

public enum Module { Shop, Billing }

// Two modules in one process: ShopDb has its outbox tables in the default schema, BillingDb in "billing".
// With the default cache, the module whose consumer runs first after the start works, and the other one looks for its
// inbox row in the wrong schema. MassTransit's maintainer calls two AddEntityFrameworkOutbox registrations on v8
// unsupported (issue 6152), so this shows what happens and is not a bug report.
[Collection(nameof(SchemaCacheCollection))]
public sealed class SchemaCacheTests : IDisposable
{
    readonly ShopFixture _shop;
    readonly string _run = Guid.NewGuid().ToString("N"); // own queues for every test
    Servers _servers = null!;

    public SchemaCacheTests(ShopFixture shop)
    {
        _shop = shop;
        SchemaCache.Clear(); // as after a restart
    }

    public void Dispose() => SchemaCache.Clear();

    [Theory]
    [InlineData(Module.Shop, Module.Billing)]
    [InlineData(Module.Billing, Module.Shop)]
    public async Task Default_cache_breaks_the_module_whose_consumer_runs_second(Module first, Module second)
    {
        await using var app = await StartAsync(schemaCaching: true);

        await AssertWorksAsync(app, first);
        await AssertFailsAsync(app, second, "The instance of entity type 'InboxState' cannot be tracked");
        await AssertWorksAsync(app, first);
        await AssertFailsAsync(app, second, "The instance of entity type 'InboxState' cannot be tracked");
    }

    // The first attempt has already committed the inbox row, so the next ones fail on its unique key.
    [Theory]
    [InlineData(Module.Shop, Module.Billing)]
    [InlineData(Module.Billing, Module.Shop)]
    public async Task Default_cache_with_retries_leaves_another_error(Module first, Module second)
    {
        await using var app = await StartAsync(schemaCaching: true, retry: true);

        await AssertWorksAsync(app, first);
        await AssertFailsAsync(app, second, "23505: duplicate key value violates unique constraint \"AK_InboxState_MessageId_ConsumerId\"");
    }

    [Theory]
    [InlineData(Module.Shop, Module.Billing)]
    [InlineData(Module.Billing, Module.Shop)]
    public async Task Without_the_cache_both_modules_work(Module first, Module second)
    {
        await using var app = await StartAsync(schemaCaching: false);

        await AssertWorksAsync(app, first);
        await AssertWorksAsync(app, second);
    }

    [Fact]
    public async Task Default_cache_works_with_one_DbContext()
    {
        await using var app = await _shop.StartAsync((services, servers) =>
        {
            _servers = servers;
            services.AddShopDb(servers);
            services.AddMassTransit(x =>
            {
                x.AddConsumer<PlaceOrderConsumer>();
                x.AddOutbox<ShopDb>(schemaCaching: true);
                x.UsingRabbitMq((context, cfg) =>
                {
                    cfg.Host(servers.RabbitMq);
                    AddEndpoint<ShopDb, PlaceOrderConsumer>(cfg, context, Module.Shop, retry: false);
                });
            });
        });

        await AssertWorksAsync(app, Module.Shop);
        await AssertWorksAsync(app, Module.Shop);
    }

    // For publishing outside a consumer. Two delivery services read the outbox tables, one for each DbContext, and the first
    // query decides the schema for both. At a normal start that is a race, so the test decides it.
    // Scoped IPublishEndpoint writes to ShopDb here, because its UseBusOutbox comes last.
    [Theory]
    [InlineData(Module.Shop, 1, 0)]
    [InlineData(Module.Billing, 0, 1)] // saved, but never sent
    public async Task Default_cache_with_two_bus_outboxes_can_leave_the_message_in_the_table(Module readsFirst, int messages, int waiting)
    {
        await using DbContext db = readsFirst == Module.Shop
            ? new ShopDb(new DbContextOptionsBuilder<ShopDb>().UseNpgsql().Options)
            : new BillingDb(new DbContextOptionsBuilder<BillingDb>().UseNpgsql().Options);
        new PostgresLockStatementProvider().GetOutboxStatement(db);

        await using var app = await _shop.StartAsync((services, servers) =>
        {
            services.AddShopDb(servers);
            services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
            services.AddMassTransit(x =>
            {
                x.AddOutbox<BillingDb>(schemaCaching: true);
                x.AddOutbox<ShopDb>(schemaCaching: true);
                x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
            });
        });
        var id = await app.PlaceOrderAsync(End.Commit, (services, message) => services.GetRequiredService<IPublishEndpoint>().Publish(message));
        await Task.Delay(TimeSpan.FromSeconds(10)); // the outbox is read every second

        await using var scope = app.Services.CreateAsyncScope();
        var inTable = await scope.ServiceProvider.GetRequiredService<ShopDb>().Set<OutboxMessage>().CountAsync();
        Assert.Equal((1, messages, waiting), (await CountRowsAsync(app, Module.Shop, id), Messages(id), inTable));
    }

    Task<ShopApp> StartAsync(bool schemaCaching, bool retry = false) => _shop.StartAsync((services, servers) =>
    {
        _servers = servers;
        services.AddShopDb(servers);
        services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
        services.AddMassTransit(x =>
        {
            x.AddConsumer<PlaceOrderConsumer>();
            x.AddConsumer<BillOrderConsumer>();
            x.AddOutbox<ShopDb>(schemaCaching: schemaCaching);
            x.AddOutbox<BillingDb>(useBusOutbox: false, schemaCaching: schemaCaching);
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(servers.RabbitMq);
                AddEndpoint<ShopDb, PlaceOrderConsumer>(cfg, context, Module.Shop, retry);
                AddEndpoint<BillingDb, BillOrderConsumer>(cfg, context, Module.Billing, retry);
            });
        });
    });

    void AddEndpoint<TDbContext, TConsumer>(IRabbitMqBusFactoryConfigurator cfg, IBusRegistrationContext context, Module module, bool retry)
        where TDbContext : DbContext where TConsumer : class, IConsumer =>
        cfg.ReceiveEndpoint(Queue(module), endpoint =>
        {
            if (retry) endpoint.UseMessageRetry(r => r.Immediate(2));
            endpoint.UseEntityFrameworkOutbox<TDbContext>(context);
            endpoint.ConfigureConsumer<TConsumer>(context);
        });

    async Task AssertWorksAsync(ShopApp app, Module module)
    {
        var id = await SendAsync(app, module);
        await WaitUntilAsync(async () => await CountRowsAsync(app, module, id) == 1 && Messages(id) == 1);

        Assert.Equal((1, 1), (await CountRowsAsync(app, module, id), Messages(id)));
        Assert.Null(await TakeErrorAsync(module));
    }

    async Task AssertFailsAsync(ShopApp app, Module module, string error)
    {
        var id = await SendAsync(app, module);
        string? found = null;
        await WaitUntilAsync(async () => (found = await TakeErrorAsync(module)) is not null);
        await Task.Delay(TimeSpan.FromSeconds(3)); // time for a message that is only late

        Assert.StartsWith(error, found);
        Assert.Equal((0, 0), (await CountRowsAsync(app, module, id), Messages(id)));
        Assert.False(_shop.FailedCommands.ContainsKey(id)); // no Fault<PlaceOrder> either
    }

    async Task<Guid> SendAsync(ShopApp app, Module module)
    {
        var id = Guid.NewGuid();
        var endpoint = await app.Services.GetRequiredService<IBus>().GetSendEndpoint(new Uri($"queue:{Queue(module)}"));
        await endpoint.Send(new PlaceOrder(id, Fail: false));
        return id;
    }

    string Queue(Module module) => $"{module}-{_run}".ToLowerInvariant();

    int Messages(Guid id) => _shop.OrderPlacedCount.GetValueOrDefault(id);

    static async Task<int> CountRowsAsync(ShopApp app, Module module, Guid id)
    {
        await using var scope = app.Services.CreateAsyncScope();
        return module == Module.Shop
            ? await scope.ServiceProvider.GetRequiredService<ShopDb>().Orders.CountAsync(o => o.Id == id)
            : await scope.ServiceProvider.GetRequiredService<BillingDb>().Invoices.CountAsync(i => i.Id == id);
    }

    // Takes one message from the module's _error queue and returns the error text that MassTransit put in its headers.
    async Task<string?> TakeErrorAsync(Module module)
    {
        await using var connection = await new ConnectionFactory { Uri = _servers.RabbitMq }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(Queue(module) + "_error", durable: true, exclusive: false, autoDelete: false);
        var message = await channel.BasicGetAsync(Queue(module) + "_error", autoAck: true);
        return message is null ? null : Encoding.UTF8.GetString((byte[])message.BasicProperties.Headers!["MT-Fault-Message"]!);
    }

    static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        for (var deadline = DateTime.UtcNow.AddSeconds(30); DateTime.UtcNow < deadline && !await condition();)
            await Task.Delay(200);
    }

    // The cache is a protected static field of this class.
    sealed class SchemaCache() : SqlLockStatementProvider(null!)
    {
        public static void Clear() => TableNames.Clear();
    }
}
