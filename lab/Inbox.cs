using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit;
using Xunit.Abstractions;

namespace Shop;

public record ShipOrder(Guid OrderId);
public record OrderShipped(Guid OrderId);
public class Shipment { public int Id { get; set; } public Guid OrderId { get; set; } }
public static class Switch { public static bool MapEntities; }
public class InboxDb(DbContextOptions<InboxDb> o) : DbContext(o)
{
    public DbSet<Shipment> Shipments => Set<Shipment>();
    protected override void OnModelCreating(ModelBuilder m)
    {
        if (!Switch.MapEntities) return;
        m.AddInboxStateEntity(); m.AddOutboxMessageEntity(); m.AddOutboxStateEntity();
    }
}
public class ShipOrderConsumer(InboxDb db) : IConsumer<ShipOrder>
{
    public static int Calls;
    public async Task Consume(ConsumeContext<ShipOrder> c)
    {
        Interlocked.Increment(ref Calls);
        db.Shipments.Add(new Shipment { OrderId = c.Message.OrderId });
        await c.Publish(new OrderShipped(c.Message.OrderId));
    }
}

public abstract class InboxRun(ITestOutputHelper output)
{
    protected async Task RunAsync(bool map)
    {
        Switch.MapEntities = map;
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
        await Task.WhenAll(pg.StartAsync(), rabbit.StartAsync());

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(pg.GetConnectionString()));
        builder.Services.Configure<MassTransitHostOptions>(o => { o.WaitUntilStarted = true; o.StartTimeout = TimeSpan.FromSeconds(60); });
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ShipOrderConsumer>();
// >>> printed: masstransit-ef-core-inbox-dup 2
x.AddEntityFrameworkOutbox<InboxDb>(o =>
{
    o.UsePostgres();
    o.DuplicateDetectionWindow = TimeSpan.FromDays(7);   // not in the test, default 30 minutes; choose your own
});
// <<<
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(rabbit.GetConnectionString()));
// >>> printed: masstransit-ef-core-inbox-dup 2
cfg.ReceiveEndpoint("ship-order", e =>
{
    e.UseMessageRetry(r => r.Interval(5, TimeSpan.FromMilliseconds(500)));   // not in the test; before the outbox, so each attempt is a new inbox pass
    e.UseEntityFrameworkOutbox<InboxDb>(context);
    e.ConfigureConsumer<ShipOrderConsumer>(context);
});
// <<<
            });
        });
        using var host = builder.Build();
        using (var s = host.Services.CreateScope()) await s.ServiceProvider.GetRequiredService<InboxDb>().Database.EnsureCreatedAsync();
        await host.StartAsync();
        output.WriteLine("STARTED");
        var id = Guid.NewGuid(); var msg = new ShipOrder(Guid.NewGuid());
        var bus = host.Services.GetRequiredService<IBus>();
        await bus.Publish(msg, c => c.MessageId = id);
        await Task.Delay(8000);
        await bus.Publish(msg, c => c.MessageId = id);
        await Task.Delay(8000);
        int rows; using (var s = host.Services.CreateScope()) rows = await s.ServiceProvider.GetRequiredService<InboxDb>().Shipments.CountAsync();
        var q = await rabbit.ExecAsync(["rabbitmqctl", "list_queues", "name", "messages"]);
        var log = await rabbit.GetLogsAsync();
        output.WriteLine($"map={map}: consumer calls {ShipOrderConsumer.Calls}, Shipment rows {rows}\n{q.Stdout}");
        // the fault text that MassTransit put on the message in the error queue
        var f = new RabbitMQ.Client.ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) };
        await using (var conn = await f.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
            try
            {
                var r = await ch.BasicGetAsync("ship-order_error", true);
                if (r?.BasicProperties.Headers is { } h)
                    foreach (var k in new[] { "MT-Fault-ExceptionType", "MT-Fault-Message" })
                        if (h.TryGetValue(k, out var v) && v is byte[] b) output.WriteLine($"{k}: {System.Text.Encoding.UTF8.GetString(b)}");
            }
            catch (Exception e) { output.WriteLine("error queue: " + e.Message); }
        await host.StopAsync();
        Assert.Equal((1, 1), (ShipOrderConsumer.Calls, rows));
    }
}
public class InboxWithoutEntities(ITestOutputHelper o) : InboxRun(o) { [Fact] public Task Run() => RunAsync(false); }
public class InboxWithEntities(ITestOutputHelper o) : InboxRun(o) { [Fact] public Task Run() => RunAsync(true); }
