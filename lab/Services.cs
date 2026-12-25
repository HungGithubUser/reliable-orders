using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Shop;
using Wolverine;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;

namespace Shop
{
    public sealed record OrderPlaced(Guid OrderId, string Kind);
    public sealed record OrderConfirmed(Guid OrderId);
}

public static class Program
{
    // v8 <postgres> <rabbitmq> <consume> <sendOutbox> <job> [shutdown timeout in s]   or   wolverine <postgres> <rabbitmq>
    public static async Task Main(string[] a)
    {
        var host = a[0] == "v8"
            ? OldService.V8.Build(a[1], a[2], bool.Parse(a[3]), bool.Parse(a[4]), bool.Parse(a[5]), a.Length > 6 ? int.Parse(a[6]) : null)
            : NewService.WolverineHost.Build(a[1], a[2]);
        host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStarted.Register(() => Console.WriteLine("READY"));
        await host.RunAsync();
        Console.WriteLine("STOPPED");
    }
}

namespace OldService
{
    public sealed class Order { public Guid Id { get; set; } }
    public sealed class Handled { public long Id { get; set; } public Guid OrderId { get; set; } public string Kind { get; set; } = ""; public string By { get; set; } = ""; }

    public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder b)
        {
            b.Entity<Order>(m => { m.ToTable("orders"); m.Property(x => x.Id).HasColumnName("id"); });
            b.Entity<Handled>(m => { m.ToTable("handled"); m.Property(x => x.OrderId).HasColumnName("order_id"); m.Property(x => x.Kind).HasColumnName("kind"); m.Property(x => x.By).HasColumnName("by"); });
            b.AddInboxStateEntity();
            b.AddOutboxMessageEntity();
            b.AddOutboxStateEntity();
        }
    }

    /// <summary>One transaction: its own row, and one published event through the consumer outbox.</summary>
    public sealed class OrderPlacedV8(OrdersDb db) : IConsumer<OrderPlaced>
    {
        public async Task Consume(ConsumeContext<OrderPlaced> context)
        {
            if (context.Message.Kind == "poison") throw new InvalidOperationException("permanent fault");
            if (context.Message.Kind == "temporary" && context.GetRedeliveryCount() == 0) throw new TimeoutException("temporary fault");
            var slow = context.Message.Kind.StartsWith("slow:");      // "slow:4500" takes 4500 ms
            await Task.Delay(slow ? int.Parse(context.Message.Kind[5..]) : 20);
            db.Add(new Handled { OrderId = context.Message.OrderId, Kind = context.Message.Kind, By = "v8" });
            await context.Publish(new OrderConfirmed(context.Message.OrderId));
        }
    }

    /// <summary>A job that somebody forgot to stop: saves an order and its event through the bus outbox.</summary>
    public sealed class Job(IServiceScopeFactory scopes) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stop)
        {
            await Task.Delay(1000, stop);
            while (!stop.IsCancellationRequested)
            {
                using var scope = scopes.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();
                var id = Guid.NewGuid();
                db.Add(new Order { Id = id });
                await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(id, "job"));
                await db.SaveChangesAsync();
                await Task.Delay(50);
            }
        }
    }

    public static class V8
    {
        public static IHost Build(string pg, string amqp, bool consume, bool sendOutbox, bool job, int? shutdownSeconds = null)
        {
            var b = Host.CreateApplicationBuilder();
            b.Logging.SetMinimumLevel(LogLevel.Warning);
            b.Services.AddDbContext<OrdersDb>(o => o.UseNpgsql(pg));
            b.Services.AddMassTransit(x =>
            {
                if (consume) x.AddConsumer<OrderPlacedV8>();
                x.AddEntityFrameworkOutbox<OrdersDb>(o =>
                {
                    o.UsePostgres();
                    o.QueryDelay = TimeSpan.FromSeconds(1);
                    o.UseBusOutbox(bo => { if (!sendOutbox) bo.DisableDeliveryService(); });
                });
                x.UsingRabbitMq((ctx, cfg) =>
                {
                    cfg.Host(new Uri(amqp));
                    if (!consume) return;
                    cfg.ReceiveEndpoint("orders", e =>
                    {
                        if (shutdownSeconds is not null) e.PrefetchCount = 60;     // Part 2: many slow handlers at once
                        e.UseDelayedRedelivery(r => { r.Handle<TimeoutException>(); r.Interval(3, TimeSpan.FromSeconds(5)); });
                        e.UseEntityFrameworkOutbox<OrdersDb>(ctx);
                        e.ConfigureConsumer<OrderPlacedV8>(ctx);
                    });
                });
            });
            b.Services.AddOptions<MassTransitHostOptions>().Configure(o => o.WaitUntilStarted = true);
            if (shutdownSeconds is { } s) b.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(s));
            if (job) b.Services.AddHostedService<Job>();      // registered last, so it is stopped first
            return b.Build();
        }
    }
}

namespace NewService
{
    public sealed record Db(string ConnectionString);

    public sealed class OrderPlacedHandler
    {
        public async Task Handle(OrderPlaced message, Db db)
        {
            if (message.Kind == "poison") throw new InvalidOperationException("permanent fault");
            await Task.Delay(20);
            await using var connection = new NpgsqlConnection(db.ConnectionString);
            await connection.OpenAsync();
            await using var insert = new NpgsqlCommand("insert into handled (order_id, kind, by) values ($1, $2, 'wolverine')", connection)
            { Parameters = { new() { Value = message.OrderId }, new() { Value = message.Kind ?? "(null)" } } };
            await insert.ExecuteNonQueryAsync();
        }
    }

    public static class WolverineHost
    {
        public static IHost Build(string postgres, string rabbitMq)
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.Services.AddSingleton(new Db(postgres));
            builder.UseWolverine(options =>
            {
                options.ServiceName = "orders-new";
                options.ApplicationAssembly = typeof(WolverineHost).Assembly;
                options.UseRuntimeCompilation();
                options.Discovery.DisableConventionalDiscovery().IncludeType<OrderPlacedHandler>();
                options.PersistMessagesWithPostgresql(postgres, "wolverine");
                options.UseRabbitMq(new Uri(rabbitMq)).AutoProvision()
                    .CustomizeDeadLetterQueueing(new DeadLetterQueue("orders-dead-letters", DeadLetterQueueMode.InteropFriendly));
                options.ListenToRabbitQueue("orders").UseDurableInbox().DefaultIncomingMessage<OrderPlaced>().UseMassTransitInterop();
            });
            return builder.Build();
        }
    }
}
