using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
namespace Lab;

public record ShipOrder(Guid OrderId);
public record OrderShipped(Guid OrderId, string Via);
public record Flaky(Guid Id, int FailTimes);

public sealed class Shipment { public Guid OrderId { get; set; } }
public sealed class InboxDb(DbContextOptions<InboxDb> o) : DbContext(o)
{
    public DbSet<Shipment> Shipments => Set<Shipment>();
    protected override void OnModelCreating(ModelBuilder m)
    {
        m.Entity<Shipment>().HasKey(s => s.OrderId);
        m.AddInboxStateEntity(); m.AddOutboxMessageEntity(); m.AddOutboxStateEntity();
    }
}

public static class Seen
{
    public static readonly ConcurrentQueue<(Guid Id, string Via, Guid? MessageId)> Events = new();
    public static readonly ConcurrentDictionary<Guid, int> Calls = new();
    public static int Thrown, Duplicates;
}
public sealed class EventCounter : IConsumer<OrderShipped>
{
    public Task Consume(ConsumeContext<OrderShipped> c) { Seen.Events.Enqueue((c.Message.OrderId, c.Message.Via, c.MessageId)); return Task.CompletedTask; }
}
// The advice on the page: insert ... on conflict do nothing through the same DbContext, and return when it gives 0 rows.
public sealed class ShipConsumer(InboxDb db) : IConsumer<ShipOrder>
{
    public async Task Consume(ConsumeContext<ShipOrder> context)
    {
        var id = context.Message.OrderId;
        var rows = await db.Database.ExecuteSqlAsync($"insert into \"Shipments\" (\"OrderId\") values ({id}) on conflict do nothing", context.CancellationToken);
        if (rows == 0) { Interlocked.Increment(ref Seen.Duplicates); return; }
        await context.Publish(new OrderShipped(id, "outbox"));
        await db.SaveChangesAsync(context.CancellationToken);
        await Task.Delay(Random.Shared.Next(0, 20));
        if (Random.Shared.Next(3) == 0) { Interlocked.Increment(ref Seen.Thrown); throw new InvalidOperationException("after the insert and the publish"); }
    }
}
public sealed class FlakyConsumer(IPublishEndpoint injected, IBus bus) : IConsumer<Flaky>
{
    public async Task Consume(ConsumeContext<Flaky> context)
    {
        var call = Seen.Calls.AddOrUpdate(context.Message.Id, 1, (_, n) => n + 1);
        await context.Publish(new OrderShipped(context.Message.Id, "context"));
        await injected.Publish(new OrderShipped(context.Message.Id, "injected"));
        await bus.Publish(new OrderShipped(context.Message.Id, "bus"));
        if (call <= context.Message.FailTimes) throw new InvalidOperationException("after the publish");
    }
}

public sealed class MassTransitTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
    RabbitMqContainer _rabbit = null!;
    public async Task InitializeAsync()
    {
        using var http = new HttpClient();
        var plugin = await http.GetByteArrayAsync("https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/rabbitmq_delayed_message_exchange-4.1.0.ez");
        Assert.Equal("567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87", Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(plugin)));
        _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine")
            .WithResourceMapping(plugin, "/opt/rabbitmq/plugins/rabbitmq_delayed_message_exchange-4.1.0.ez")
            .WithResourceMapping(Encoding.ASCII.GetBytes("[rabbitmq_prometheus,rabbitmq_delayed_message_exchange]."), "/etc/rabbitmq/enabled_plugins").Build();
        await Task.WhenAll(_pg.StartAsync(), _rabbit.StartAsync());
        Seen.Events.Clear(); Seen.Calls.Clear(); Seen.Thrown = 0; Seen.Duplicates = 0;
    }
    public async Task DisposeAsync() { await _pg.DisposeAsync(); await _rabbit.DisposeAsync(); }

    async Task<IHost> Start(Action<IRabbitMqReceiveEndpointConfigurator, IRegistrationContext> ship)
    {
        var b = Host.CreateApplicationBuilder(); b.Logging.ClearProviders();
        b.Services.AddOptions<MassTransitHostOptions>().Configure(o => { o.WaitUntilStarted = true; o.StartTimeout = TimeSpan.FromSeconds(60); });
        b.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(_pg.GetConnectionString()));
        b.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ShipConsumer>(); x.AddConsumer<FlakyConsumer>(); x.AddConsumer<EventCounter>();
            x.AddEntityFrameworkOutbox<InboxDb>(o => o.UsePostgres());
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()));
                cfg.ReceiveEndpoint("work", e => ship(e, context));
                cfg.ReceiveEndpoint("events", e => e.ConfigureConsumer<EventCounter>(context));
            });
        });
        var host = b.Build();
        using (var s = host.Services.CreateScope()) await s.ServiceProvider.GetRequiredService<InboxDb>().Database.EnsureCreatedAsync();
        await host.StartAsync(); return host;
    }
    async Task<int> Depth(string queue)
    {
        var r = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", "list_queues", "name", "messages"]);
        var l = r.Stdout.Split('\n').Select(x => x.Trim().Split('\t')).FirstOrDefault(p => p[0] == queue);
        return l is null ? 0 : int.Parse(l[1]);
    }
    async Task Quiet(int maxSeconds)
    {
        var sw = Stopwatch.StartNew(); var still = 0; var was = -1;
        while (still < 6 && sw.Elapsed.TotalSeconds < maxSeconds)
        {
            await Task.Delay(1000);
            var now = Seen.Events.Count; still = now == was && await Depth("work") == 0 && await Depth("events") == 0 ? still + 1 : 0; was = now;
        }
        output.WriteLine($"  quiet after {sw.Elapsed.TotalSeconds:0} s");
    }

    [Theory] [InlineData(false)] [InlineData(true)]
    public async Task On_conflict_do_nothing_then_return(bool killConnections)
    {
        using var host = await Start((e, ctx) =>
        {
            e.UseMessageRetry(r => r.Interval(20, TimeSpan.FromMilliseconds(200)));
            e.UseEntityFrameworkOutbox<InboxDb>(ctx);
            e.ConfigureConsumer<ShipConsumer>(ctx);
        });
        var bus = host.Services.GetRequiredService<IBus>();
        var orders = Enumerable.Range(0, 300).Select(_ => Guid.NewGuid()).ToList();
        using var stop = new CancellationTokenSource(); var killed = 0;
        var killer = Task.Run(async () =>
        {
            while (killConnections && !stop.IsCancellationRequested)
            {
                try { killed += Convert.ToInt32(await Sql.Run(_pg.GetConnectionString() + ";Application Name=killer;Pooling=false", "select count(pg_terminate_backend(pid)) from (select pid from pg_stat_activity where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle' order by random() limit 3) x")); } catch { }
                await Task.Delay(100);
            }
        });
        foreach (var chunk in orders.Chunk(20)) { await Task.WhenAll(chunk.SelectMany(o => Enumerable.Range(0, 3).Select(_ => bus.Publish(new ShipOrder(o))))); await Task.Delay(300); }
        await Task.Delay(5000); stop.Cancel(); await killer;
        await Quiet(180);
        var perOrder = Seen.Events.GroupBy(e => e.Id).ToDictionary(g => g.Key, g => g.Count());
        var rows = Convert.ToInt32(await Sql.Run(_pg.GetConnectionString(), "select count(*) from \"Shipments\""));
        var lost = orders.Count(o => !perOrder.ContainsKey(o)); var twice = perOrder.Count(p => p.Value > 1);
        var sameId = Seen.Events.GroupBy(e => e.Id).Where(g => g.Count() > 1).All(g => g.Select(x => x.MessageId).Distinct().Count() == 1);
        output.WriteLine($"RESULT on conflict + return, kill connections={killConnections}: 300 orders x 3 copies, shipments {rows}, orders without event {lost}, orders with more than one event {twice} (same MessageId: {sameId}), 0-row returns {Seen.Duplicates}, throws {Seen.Thrown}, connections killed {killed}, in work_error {await Depth("work_error")}, outbox rows left {await Sql.Run(_pg.GetConnectionString(), "select count(*) from \"OutboxMessage\"")}");
        await host.StopAsync();
        Assert.Equal(0, lost);
    }

    public enum Setup { None, OutboxLast, OutboxFirst }
    [Theory] [InlineData(Setup.None)] [InlineData(Setup.OutboxLast)] [InlineData(Setup.OutboxFirst)]
    public async Task In_memory_outbox(Setup setup)
    {
        using var host = await Start((e, ctx) =>
        {
            if (setup == Setup.OutboxFirst) e.UseInMemoryOutbox(ctx);
            e.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2)));
            e.UseMessageRetry(r => r.Interval(3, TimeSpan.FromMilliseconds(100)));
            if (setup == Setup.OutboxLast) e.UseInMemoryOutbox(ctx);
            e.ConfigureConsumer<FlakyConsumer>(ctx);
        });
        var bus = host.Services.GetRequiredService<IBus>();
        foreach (var fail in new[] { 0, 2, 5, 1000 })
        {
            var id = Guid.NewGuid(); await bus.Publish(new Flaky(id, fail)); await Task.Delay(fail > 4 ? 8000 : 2500);
            string N(string via) => Seen.Events.Count(e => e.Id == id && e.Via == via).ToString();
            output.WriteLine($"RESULT in-memory outbox {setup}, fails first {fail}: handler calls {Seen.Calls.GetValueOrDefault(id)}, events via context {N("context")}, injected {N("injected")}, IBus {N("bus")}");
        }
        await host.StopAsync();
    }
}
