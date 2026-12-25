using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Shop
{
    // The message contract. Both services use the same type, in the same namespace.
    public sealed record OrderPlaced(Guid OrderId, string Kind);
}

namespace OldService
{
    using Shop;

    public sealed class Order { public Guid Id { get; set; } public string Kind { get; set; } = ""; }
    public sealed class Handled { public long Id { get; set; } public Guid OrderId { get; set; } public string Kind { get; set; } = ""; public string By { get; set; } = ""; }

    public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
    {
        public DbSet<Order> Orders => Set<Order>();
        public DbSet<Handled> Handled => Set<Handled>();
        protected override void OnModelCreating(ModelBuilder b)
        {
            b.Entity<Order>().ToTable("orders");
            b.Entity<Handled>(m => { m.ToTable("handled"); m.Property(x => x.OrderId).HasColumnName("order_id"); m.Property(x => x.Kind).HasColumnName("kind"); m.Property(x => x.By).HasColumnName("by"); });
            b.AddInboxStateEntity();
            b.AddOutboxMessageEntity();
            b.AddOutboxStateEntity();
        }
    }

    public sealed class OrderPlacedV8(OrdersDb db) : IConsumer<OrderPlaced>
    {
        public static volatile bool Bug = true;   // the fault that sends "delayed" to redelivery and "error" to _error

        public Task Consume(ConsumeContext<OrderPlaced> context)
        {
            if (Bug && context.Message.Kind == "delayed") throw new TimeoutException("temporary fault");
            if (Bug && context.Message.Kind == "error") throw new InvalidOperationException("permanent fault");
            db.Handled.Add(new Handled { OrderId = context.Message.OrderId, Kind = context.Message.Kind, By = "v8" });
            return Task.CompletedTask;            // the EF Core outbox filter saves
        }
    }

    public static class V8
    {
        public const string Queue = "orders";

        public static IHost Build(string pg, string amqp, bool consume, bool sendOutbox, TimeSpan redelivery, ILoggerProvider logs)
        {
            var b = Host.CreateApplicationBuilder();
            b.Logging.ClearProviders().AddProvider(logs).SetMinimumLevel(LogLevel.Warning);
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
                    cfg.ReceiveEndpoint(Queue, e =>
                    {
                        e.UseDelayedRedelivery(r => { r.Handle<TimeoutException>(); r.Interval(3, redelivery); });
                        e.UseEntityFrameworkOutbox<OrdersDb>(ctx);
                        e.ConfigureConsumer<OrderPlacedV8>(ctx);
                    });
                });
            });
            b.Services.AddOptions<MassTransitHostOptions>().Configure(o => o.WaitUntilStarted = true);
            return b.Build();
        }
    }
}
