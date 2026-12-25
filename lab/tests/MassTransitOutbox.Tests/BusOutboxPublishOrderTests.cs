using System.Collections.Concurrent;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;

namespace MassTransitOutbox.Tests;

// MassTransit's bus outbox (AddEntityFrameworkOutbox + UseBusOutbox) does not send a message when
// you call Publish: it adds an OutboxMessage entity to the DbContext, and the message exists only
// once SaveChangesAsync stores it in the same transaction as your own changes. So outside a consumer,
// Publish must come before SaveChangesAsync. Published after it, the message is never stored or sent.
public sealed class BusOutboxPublishOrderTests : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder().WithImage("postgres:17-alpine").Build();

    public Task InitializeAsync() => _postgres.StartAsync();

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    [Fact]
    public async Task Publish_before_SaveChanges_is_stored_and_delivered()
    {
        using var host = await StartHostAsync();
        var id = Guid.NewGuid();

        using (var scope = host.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            db.Passes.Add(new Pass { Id = id });
            await publish.Publish(new PassExpired(id));
            await db.SaveChangesAsync();
        }

        Assert.True(await PassExpiredConsumer.WaitForAsync(id, TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task Publish_after_SaveChanges_is_never_stored_or_delivered()
    {
        using var host = await StartHostAsync();
        var id = Guid.NewGuid();

        using (var scope = host.Services.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            db.Passes.Add(new Pass { Id = id });
            await db.SaveChangesAsync();
            await publish.Publish(new PassExpired(id)); // no exception: it only adds an entity
        }

        // Longer than the delivery service's default QueryDelay (10 s), so a stored message would have been sent.
        Assert.False(await PassExpiredConsumer.WaitForAsync(id, TimeSpan.FromSeconds(15)));

        using var check = host.Services.CreateScope();
        var checkDb = check.ServiceProvider.GetRequiredService<ShopDb>();
        Assert.True(await checkDb.Passes.AnyAsync(p => p.Id == id));        // the state change was committed
        Assert.Equal(0, await checkDb.Set<OutboxMessage>().CountAsync());   // but no message was ever stored
    }

    async Task<IHost> StartHostAsync()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<ShopDb>(o => o.UseNpgsql(_postgres.GetConnectionString()));
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<PassExpiredConsumer>();
            x.AddEntityFrameworkOutbox<ShopDb>(o =>
            {
                o.UsePostgres();
                o.UseBusOutbox();
            });
            x.UsingInMemory((context, cfg) => cfg.ConfigureEndpoints(context));
        });
        var host = builder.Build();
        using (var scope = host.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<ShopDb>().Database.EnsureCreatedAsync();
        await host.StartAsync();
        return host;
    }
}

public sealed record PassExpired(Guid PassId);

public sealed class PassExpiredConsumer : IConsumer<PassExpired>
{
    static readonly ConcurrentDictionary<Guid, TaskCompletionSource> Received = new();

    static TaskCompletionSource For(Guid id) =>
        Received.GetOrAdd(id, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

    public Task Consume(ConsumeContext<PassExpired> context)
    {
        For(context.Message.PassId).TrySetResult();
        return Task.CompletedTask;
    }

    public static async Task<bool> WaitForAsync(Guid id, TimeSpan timeout) =>
        await Task.WhenAny(For(id).Task, Task.Delay(timeout)) == For(id).Task;
}

public sealed class Pass
{
    public Guid Id { get; set; }
}

public sealed class ShopDb(DbContextOptions<ShopDb> options) : DbContext(options)
{
    public DbSet<Pass> Passes => Set<Pass>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddInboxStateEntity();
        modelBuilder.AddOutboxMessageEntity();
        modelBuilder.AddOutboxStateEntity();
    }
}
