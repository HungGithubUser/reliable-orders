using System.Collections.Concurrent;
using System.Text.Json;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// Reliability review of the outbox in mehmetozkaya/EshopModularMonoliths (MIT), commit a6994d96cb2e06aaef600184a93a0faaad88b29b,
// src/Modules/Basket/Basket/Data/Processors/OutboxProcessor.cs. The body of one processing pass below is copied from that file
// (MIT License, Copyright (c) Mehmet Ozkaya); the only change is that the while/Task.Delay(10 s) loop around it is replaced
// by a method that runs one pass, so the test can run passes back to back. The outbox table runs on real PostgreSQL; the
// bus is MassTransit's in-memory transport. A publish failure is simulated with a publish filter.
public sealed class EshopModularMonolithsOutboxTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new BasketDbContext(_postgres.GetConnectionString());
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    // --- the parts of the reviewed module the processor needs -------------------------------------------------------

    public sealed class OutboxMessage
    {
        public Guid Id { get; set; }
        public string Type { get; set; } = default!;
        public string Content { get; set; } = default!;
        public DateTime OccuredOn { get; set; } = default!;
        public DateTime? ProcessedOn { get; set; } = default!;
    }

    public sealed class BasketDbContext(string cs) : DbContext
    {
        public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) => b.UseNpgsql(cs);
        protected override void OnModelCreating(ModelBuilder builder) => builder.HasDefaultSchema("basket");
    }

    public record BasketCheckoutIntegrationEvent
    {
        public Guid CheckoutId { get; init; }
        public string UserName { get; init; } = "";
        public decimal TotalPrice { get; init; }
    }

    // One pass of OutboxProcessor.ExecuteAsync, copied from the reviewed repository (see the header).
    static async Task ProcessOnce(BasketDbContext dbContext, IBus bus, ILogger logger, CancellationToken stoppingToken)
    {
        try
        {
            var outboxMessages = await dbContext.OutboxMessages
                .Where(m => m.ProcessedOn == null)
                .ToListAsync(stoppingToken);

            foreach (var message in outboxMessages)
            {
                var eventType = Type.GetType(message.Type);
                if (eventType == null)
                {
                    logger.LogWarning("Could not resolve type: {Type}", message.Type);
                    continue;
                }

                var eventMessage = JsonSerializer.Deserialize(message.Content, eventType);
                if (eventMessage == null)
                {
                    logger.LogWarning("Could not deserialize message: {Content}", message.Content);
                    continue;
                }

                await bus.Publish(eventMessage, stoppingToken);

                message.ProcessedOn = DateTime.UtcNow;

                logger.LogInformation("Successfully processed outbox message with ID: {Id}", message.Id);
            }

            await dbContext.SaveChangesAsync(stoppingToken);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Error processing outbox messages");
        }
    }

    // The fix (not from the reviewed repository): claim the rows in order and lock them, stop at the first failed publish,
    // and commit the ProcessedOn of everything that was published before it.
    static async Task FixedProcessOnce(BasketDbContext dbContext, IBus bus, ILogger logger, CancellationToken stoppingToken)
    {
        await using var transaction = await dbContext.Database.BeginTransactionAsync(stoppingToken);
        var outboxMessages = await dbContext.OutboxMessages
            .FromSql($"""SELECT * FROM basket."OutboxMessages" WHERE "ProcessedOn" IS NULL ORDER BY "OccuredOn" LIMIT 100 FOR UPDATE SKIP LOCKED""")
            .ToListAsync(stoppingToken);

        foreach (var message in outboxMessages)
        {
            var eventType = Type.GetType(message.Type);
            var eventMessage = eventType is null ? null : JsonSerializer.Deserialize(message.Content, eventType);
            if (eventMessage is null) { logger.LogWarning("Unreadable outbox message {Id}", message.Id); continue; }
            try
            {
                await bus.Publish(eventMessage, stoppingToken);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Publishing outbox message {Id} failed; stopping this pass", message.Id);
                break;                                        // keep order: later messages wait for this one
            }
            message.ProcessedOn = DateTime.UtcNow;
        }

        await dbContext.SaveChangesAsync(stoppingToken);      // the marks for everything published so far
        await transaction.CommitAsync(stoppingToken);
    }

    // --- test harness ---------------------------------------------------------------------------------------------

    static class PublishFailure { public static int FailOnPublishNumber; public static int Count; }

    sealed class FailNthPublish<T> : IFilter<PublishContext<T>> where T : class
    {
        public Task Send(PublishContext<T> context, IPipe<PublishContext<T>> next)
        {
            if (Interlocked.Increment(ref PublishFailure.Count) == PublishFailure.FailOnPublishNumber)
                throw new InvalidOperationException("broker unavailable (simulated)");
            return next.Send(context);
        }
        public void Probe(ProbeContext context) { }
    }

    public sealed class CheckoutRecorder : IConsumer<BasketCheckoutIntegrationEvent>
    {
        public static readonly ConcurrentQueue<Guid> Received = new();
        public Task Consume(ConsumeContext<BasketCheckoutIntegrationEvent> context) { Received.Enqueue(context.Message.CheckoutId); return Task.CompletedTask; }
    }

    async Task<ServiceProvider> StartBusAsync()
    {
        var services = new ServiceCollection();
        services.AddMassTransit(x =>
        {
            x.AddConsumer<CheckoutRecorder>();
            x.UsingInMemory((context, cfg) =>
            {
                cfg.UsePublishFilter(typeof(FailNthPublish<>), context);
                cfg.ConfigureEndpoints(context);
            });
        });
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IBusControl>().StartAsync();
        return provider;
    }

    async Task<List<Guid>> WriteCheckoutsAsync(int count)
    {
        var ids = new List<Guid>();
        await using var db = new BasketDbContext(_postgres.GetConnectionString());
        await db.OutboxMessages.ExecuteDeleteAsync();
        for (var i = 0; i < count; i++)
        {
            var e = new BasketCheckoutIntegrationEvent { CheckoutId = Guid.NewGuid(), UserName = $"user-{i}", TotalPrice = 100 + i };
            ids.Add(e.CheckoutId);
            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = Guid.NewGuid(),
                Type = typeof(BasketCheckoutIntegrationEvent).AssemblyQualifiedName!,
                Content = JsonSerializer.Serialize(e),
                OccuredOn = DateTime.UtcNow.AddMilliseconds(i),
            });
        }
        await db.SaveChangesAsync();
        return ids;
    }

    static async Task WaitForDeliveriesAsync(int expected)
    {
        for (var i = 0; i < 100 && CheckoutRecorder.Received.Count < expected; i++) await Task.Delay(50);
        await Task.Delay(300);                                // and a little longer, to see any extra deliveries
    }

    [Fact]
    public async Task One_failed_publish_republishes_every_message_before_it()
    {
        CheckoutRecorder.Received.Clear();
        PublishFailure.Count = 0;
        PublishFailure.FailOnPublishNumber = 4;               // the 4th publish of the first pass fails
        var ids = await WriteCheckoutsAsync(5);
        await using var provider = await StartBusAsync();
        var bus = provider.GetRequiredService<IBus>();

        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            await ProcessOnce(db, bus, NullLogger.Instance, default);      // first pass: publishes 1-3, fails on 4
        await WaitForDeliveriesAsync(3);
        var afterFirstPass = CheckoutRecorder.Received.Count;
        int unprocessedAfterFirst;
        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            unprocessedAfterFirst = await db.OutboxMessages.CountAsync(m => m.ProcessedOn == null);

        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            await ProcessOnce(db, bus, NullLogger.Instance, default);      // next pass (10 s later in the real service)
        await WaitForDeliveriesAsync(afterFirstPass + 5);

        var perCheckout = ids.Select(id => CheckoutRecorder.Received.Count(r => r == id)).ToList();
        output.WriteLine($"after the first pass: {afterFirstPass} delivered, {unprocessedAfterFirst} of 5 outbox rows still unprocessed");
        output.WriteLine($"after the second pass: {CheckoutRecorder.Received.Count} deliveries for 5 checkouts; deliveries per checkout: {string.Join(", ", perCheckout)}");
        Assert.Equal(3, afterFirstPass);
        Assert.Equal(5, unprocessedAfterFirst);               // the three published messages were not marked
        Assert.Equal(8, CheckoutRecorder.Received.Count);
        Assert.Equal(3, perCheckout.Count(n => n == 2));      // which three varies: the query has no ORDER BY
        Assert.Equal(2, perCheckout.Count(n => n == 1));
        await provider.GetRequiredService<IBusControl>().StopAsync();
    }

    [Fact]
    public async Task Two_instances_publish_every_message_twice()
    {
        CheckoutRecorder.Received.Clear();
        PublishFailure.Count = 0;
        PublishFailure.FailOnPublishNumber = -1;              // no failures
        var ids = await WriteCheckoutsAsync(20);
        await using var provider = await StartBusAsync();
        var bus = provider.GetRequiredService<IBus>();

        // Two replicas of the module, each with its own OutboxProcessor, running a pass at the same moment.
        using var start = new Barrier(2);
        await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(async () =>
        {
            await using var db = new BasketDbContext(_postgres.GetConnectionString());
            await db.Database.OpenConnectionAsync();
            start.SignalAndWait();
            await ProcessOnce(db, bus, NullLogger.Instance, default);
        })));
        await WaitForDeliveriesAsync(40);

        var twice = ids.Count(id => CheckoutRecorder.Received.Count(r => r == id) == 2);
        output.WriteLine($"two processors, 20 checkouts: {CheckoutRecorder.Received.Count} deliveries; checkouts delivered twice: {twice}");
        Assert.True(CheckoutRecorder.Received.Count > 20);
        await provider.GetRequiredService<IBusControl>().StopAsync();
    }

    [Fact]
    public async Task Fixed_one_failed_publish_republishes_nothing()
    {
        CheckoutRecorder.Received.Clear();
        PublishFailure.Count = 0;
        PublishFailure.FailOnPublishNumber = 4;
        var ids = await WriteCheckoutsAsync(5);
        await using var provider = await StartBusAsync();
        var bus = provider.GetRequiredService<IBus>();

        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            await FixedProcessOnce(db, bus, NullLogger.Instance, default);
        await WaitForDeliveriesAsync(3);
        int unprocessedAfterFirst;
        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            unprocessedAfterFirst = await db.OutboxMessages.CountAsync(m => m.ProcessedOn == null);
        await using (var db = new BasketDbContext(_postgres.GetConnectionString()))
            await FixedProcessOnce(db, bus, NullLogger.Instance, default);
        await WaitForDeliveriesAsync(5);

        var perCheckout = ids.Select(id => CheckoutRecorder.Received.Count(r => r == id)).ToList();
        output.WriteLine($"fixed: after the first pass {unprocessedAfterFirst} of 5 unprocessed; after the second pass {CheckoutRecorder.Received.Count} deliveries; per checkout, in outbox order: {string.Join(", ", perCheckout)}; delivery order matches outbox order: {CheckoutRecorder.Received.SequenceEqual(ids)}");
        Assert.Equal(2, unprocessedAfterFirst);
        Assert.Equal(new[] { 1, 1, 1, 1, 1 }, perCheckout);
        await provider.GetRequiredService<IBusControl>().StopAsync();
    }

    [Fact]
    public async Task Fixed_two_instances_publish_every_message_once()
    {
        CheckoutRecorder.Received.Clear();
        PublishFailure.Count = 0;
        PublishFailure.FailOnPublishNumber = -1;
        var ids = await WriteCheckoutsAsync(20);
        await using var provider = await StartBusAsync();
        var bus = provider.GetRequiredService<IBus>();

        using var start = new Barrier(2);
        await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(async () =>
        {
            await using var db = new BasketDbContext(_postgres.GetConnectionString());
            await db.Database.OpenConnectionAsync();
            start.SignalAndWait();
            await FixedProcessOnce(db, bus, NullLogger.Instance, default);
        })));
        await WaitForDeliveriesAsync(20);

        var twice = ids.Count(id => CheckoutRecorder.Received.Count(r => r == id) == 2);
        output.WriteLine($"fixed, two processors, 20 checkouts: {CheckoutRecorder.Received.Count} deliveries; delivered twice: {twice}");
        Assert.Equal(20, CheckoutRecorder.Received.Count);
        Assert.Equal(0, twice);
        await provider.GetRequiredService<IBusControl>().StopAsync();
    }
}
