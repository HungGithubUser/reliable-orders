using System.Collections.Concurrent;
using System.Linq.Expressions;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace MassTransitOutbox.Tests.SkippedOutbox;

[CollectionDefinition(nameof(ShopCollection))]
public sealed class ShopCollection : ICollectionFixture<ShopFixture>;

public enum End { Commit, Rollback }

public sealed record Servers(string Postgres, Uri RabbitMq);

// PostgreSQL 17 and RabbitMQ 4.1, shared by the tests in this folder, and a separate bus that counts what arrives.
// Every test starts its own application with its own database.
public sealed class ShopFixture : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    IHost _observer = null!;

    public ConcurrentDictionary<Guid, int> OrderPlacedCount { get; } = new();
    public ConcurrentDictionary<Guid, bool> FailedCommands { get; } = new();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
        _observer = BuildHost(services => services.AddMassTransit(x => x.UsingRabbitMq((_, cfg) =>
        {
            cfg.Host(new Uri(_rabbit.GetConnectionString()));
            cfg.ReceiveEndpoint("observer", e =>
            {
                e.Handler<OrderPlaced>(m =>
                {
                    OrderPlacedCount.AddOrUpdate(m.Message.Id, 1, (_, n) => n + 1);
                    return Task.CompletedTask;
                });
                // MassTransit publishes this once, after the last attempt.
                e.Handler<Fault<PlaceOrder>>(m =>
                {
                    FailedCommands[m.Message.Message.Id] = true;
                    return Task.CompletedTask;
                });
            });
        })));
        await _observer.StartAsync();
    }

    public async Task DisposeAsync()
    {
        await _observer.StopAsync();
        _observer.Dispose();
        await Task.WhenAll(_postgres.DisposeAsync().AsTask(), _rabbit.DisposeAsync().AsTask());
    }

    public async Task<ShopApp> StartAsync(Action<IServiceCollection, Servers> register)
    {
        var database = new NpgsqlConnectionStringBuilder(_postgres.GetConnectionString()) { Database = $"shop_{Guid.NewGuid():N}" };
        var servers = new Servers(database.ConnectionString, new Uri(_rabbit.GetConnectionString()));
        var recorder = new OutboxRecorder();
        var host = BuildHost(services =>
        {
            register(services, servers);
            services.ConfigureDbContext<ShopDb>(o => o.AddInterceptors(recorder)); // after the application's own registration
        });
        await using (var scope = host.Services.CreateAsyncScope())
        {
            await scope.ServiceProvider.GetRequiredService<ShopDb>().Database.EnsureCreatedAsync();
            if (scope.ServiceProvider.GetService<BillingDb>() is { } billing)
                await billing.GetService<IRelationalDatabaseCreator>().CreateTablesAsync();
        }
        await host.StartAsync();
        return new ShopApp(this, host, recorder, servers.Postgres);
    }

    static IHost BuildHost(Action<IServiceCollection> register)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        register(builder.Services);
        builder.Services.Configure<MassTransitHostOptions>(o => o.WaitUntilStarted = true);
        return builder.Build();
    }
}

public sealed class ShopApp(ShopFixture shop, IHost host, OutboxRecorder recorder, string connectionString) : IAsyncDisposable
{
    public IServiceProvider Services => host.Services;

    // What a web request does: add the order, publish, save, and commit its own transaction.
    // Without `publish`, EventInterceptor publishes during the save.
    public async Task<Guid> PlaceOrderAsync(End end, Func<IServiceProvider, OrderPlaced, Task>? publish = null)
    {
        var id = Guid.NewGuid();
        await using var scope = Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
        await using var transaction = await db.Database.BeginTransactionAsync();
        db.Orders.Add(new Order { Id = id, RaiseEvent = publish is null });
        if (publish is not null) await publish(scope.ServiceProvider, new OrderPlaced(id));
        await db.SaveChangesAsync();
        await transaction.EndAsync(end);
        return id;
    }

    // Sends PlaceOrder to the application's consumer and waits until it has saved the order or has failed for good.
    public async Task<Guid> SendPlaceOrderAsync(End end)
    {
        var id = Guid.NewGuid();
        var endpoint = await Services.GetRequiredService<IBus>().GetSendEndpoint(new Uri("queue:place-order"));
        await endpoint.Send(new PlaceOrder(id, Fail: end == End.Rollback));
        var finished = await WaitUntilAsync(async () => end == End.Commit ? await CountOrdersAsync(id) == 1 : shop.FailedCommands.ContainsKey(id));
        Assert.True(finished, "The consumer did not finish, so a count of 0 messages would prove nothing.");
        return id;
    }

    // `savedTogether` is what the recorder must say. It is checked after a commit only: it cannot see a rollback.
    public async Task AssertAsync(Guid id, End end, int orders, int messages, bool savedTogether)
    {
        await WaitUntilAsync(() => Task.FromResult(MessageCount(id) >= messages));
        await Task.Delay(TimeSpan.FromSeconds(5)); // the outbox is read every second: time for a message too many

        Assert.Equal((orders, messages), (await CountOrdersAsync(id), MessageCount(id)));
        Assert.Equal(0, await CountAsync<OutboxMessage>(_ => true)); // nothing is waiting: a missing message is lost, not late
        if (end == End.Commit) Assert.Equal(savedTogether, recorder.SavedTogether<Order, OrderPlaced>());
    }

    int MessageCount(Guid id) => shop.OrderPlacedCount.GetValueOrDefault(id);

    Task<int> CountOrdersAsync(Guid id) => CountAsync<Order>(o => o.Id == id);

    async Task<int> CountAsync<TEntity>(Expression<Func<TEntity, bool>> filter) where TEntity : class
    {
        await using var scope = Services.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<ShopDb>().Set<TEntity>().CountAsync(filter);
    }

    // False when the condition is still not met after 30 seconds.
    static async Task<bool> WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) return false;
            await Task.Delay(100);
        }
        return true;
    }

    public async ValueTask DisposeAsync()
    {
        await host.StopAsync();
        host.Dispose();
        await using var connection = new NpgsqlConnection(connectionString);
        NpgsqlConnection.ClearPool(connection);
    }
}

static class Setup
{
    public static Task EndAsync(this IDbContextTransaction transaction, End end) =>
        end == End.Commit ? transaction.CommitAsync() : transaction.RollbackAsync();

    public static void AddShopDb(this IServiceCollection services, Servers servers, TakeEndpoint? events = null) =>
        services.AddDbContext<ShopDb>((scope, o) =>
        {
            o.UseNpgsql(servers.Postgres);
            if (events is { } take) o.AddInterceptors(new EventInterceptor(scope, take));
        });

    public static void AddOutbox<TDbContext>(this IBusRegistrationConfigurator x, bool useBusOutbox = true, bool schemaCaching = false) where TDbContext : DbContext =>
        x.AddEntityFrameworkOutbox<TDbContext>(o =>
        {
            o.QueryDelay = TimeSpan.FromSeconds(1);
            // MassTransit's default is on. Off is needed when two DbContexts keep these tables in different schemas (SchemaCacheTests).
            o.UsePostgres(enableSchemaCaching: schemaCaching);
            if (useBusOutbox) o.UseBusOutbox();
        });
}
