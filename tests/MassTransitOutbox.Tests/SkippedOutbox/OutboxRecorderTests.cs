using System.Transactions;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// RequestOutboxTests and ConsumerOutboxTests check the recorder against every correct and every wrong set-up.
// These two show its limits: a pass for a lost message, and a failure for code that is correct.
[Collection(nameof(ShopCollection))]
public sealed class OutboxRecorderTests(ShopFixture shop)
{
    [Fact]
    public async Task False_green_the_message_was_saved_only_in_an_attempt_that_rolled_back()
    {
        await using var app = await shop.StartAsync(OutboxWithRetryOnFailure);
        var id = Guid.NewGuid();
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
            await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(id)); // outside the retry
            var attempt = 0;
            await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
            {
                if (++attempt > 1) db.ChangeTracker.Clear(); // also removes the message
                await using var transaction = await db.Database.BeginTransactionAsync();
                db.Orders.Add(new Order { Id = id });
                await db.SaveChangesAsync();
                if (attempt == 1) throw new TimeoutException("planned failure, retried by EnableRetryOnFailure");
                await transaction.CommitAsync();
            });
            Assert.Equal(2, attempt);
        }

        // The order is there and its message is lost, but the recorder saw both in the first attempt.
        await app.AssertAsync(id, End.Commit, orders: 1, messages: 0, savedTogether: true);
    }

    [Theory]
    [InlineData(End.Commit, 1, 1)]
    [InlineData(End.Rollback, 0, 0)]
    public async Task False_red_two_saves_in_one_TransactionScope_are_atomic(End end, int orders, int messages)
    {
        await using var app = await shop.StartAsync(Outbox);
        var id = Guid.NewGuid();
        await using (var scope = app.Services.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<ShopDb>();
            using var transaction = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            db.Orders.Add(new Order { Id = id });
            await db.SaveChangesAsync();
            await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(id));
            await db.SaveChangesAsync();
            if (end == End.Commit) transaction.Complete();
        }

        // Saved together, or not at all. The recorder does not see the TransactionScope and takes the saves for two transactions.
        await app.AssertAsync(id, end, orders, messages, savedTogether: false);
    }

    static void Outbox(IServiceCollection services, Servers servers)
    {
        services.AddShopDb(servers);
        AddMassTransit(services, servers);
    }

    static void OutboxWithRetryOnFailure(IServiceCollection services, Servers servers)
    {
        services.AddDbContext<ShopDb>(o => o.UseNpgsql(servers.Postgres, npgsql => npgsql.EnableRetryOnFailure()));
        AddMassTransit(services, servers);
    }

    static void AddMassTransit(IServiceCollection services, Servers servers) => services.AddMassTransit(x =>
    {
        x.AddOutbox<ShopDb>();
        x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
    });
}
