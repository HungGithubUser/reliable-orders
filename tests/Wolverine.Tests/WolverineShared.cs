using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;

namespace Wolverine.Tests;

// The business data: one row per order. The message: OrderPlaced, sent to the RabbitMQ queue "orders-placed".
public sealed class Order
{
    public Guid Id { get; set; }
    public DateTimeOffset PlacedAt { get; set; }
}

public sealed record OrderPlaced(Guid OrderId);

public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(map =>
        {
            map.ToTable("orders");
            map.HasKey(x => x.Id);
            map.Property(x => x.Id).HasColumnName("id");
            map.Property(x => x.PlacedAt).HasColumnName("placed_at");
        });
    }
}

public enum SendMode
{
    DurableOutbox,      // PersistMessagesWithPostgresql + UseDurableOutboxOnAllSendingEndpoints + IDbContextOutbox<T>
    Inline,             // Wolverine's default for a RabbitMQ queue (RabbitMqQueue.cs: Mode = EndpointMode.Inline)
    BufferedInMemory,   // .BufferedInMemory() on the subscriber
}

// Everything the tests and the child process (Program.cs) share: the host, the publish call, and a few database and
// broker probes.
public static class Shop
{
    public const string Queue = "orders-placed";
    public const string Schema = "wolverine";

    public static IHost BuildHost(string postgres, string amqp, SendMode mode, ILoggerProvider? logs = null,
        bool publisherConfirms = false)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.SetMinimumLevel(LogLevel.Information);
        if (logs != null) builder.Logging.AddProvider(logs);

        builder.UseWolverine(opts =>
        {
            opts.ApplicationAssembly = typeof(Shop).Assembly;
            opts.ServiceName = "orders";
            opts.UseRuntimeCompilation();

            var rabbit = opts.UseRabbitMq(new Uri(amqp)).AutoProvision();
            if (publisherConfirms)
                rabbit.ConfigureChannelCreation(o =>
                {
                    o.PublisherConfirmationsEnabled = true;          // default: false
                    o.PublisherConfirmationTrackingEnabled = true;   // default: false
                });
            var subscriber = opts.PublishMessage<OrderPlaced>().ToRabbitQueue(Queue);

            if (mode == SendMode.DurableOutbox)
            {
                // The outbox: envelopes are written to wolverine.wolverine_outgoing_envelopes in the same
                // transaction as the order, and a background agent sends them and deletes the rows.
                opts.PersistMessagesWithPostgresql(postgres, Schema);
                opts.Policies.UseDurableOutboxOnAllSendingEndpoints();
                opts.Services.AddDbContextWithWolverineIntegration<OrdersDb>(x => x.UseNpgsql(postgres), Schema);
            }
            else
            {
                if (mode == SendMode.BufferedInMemory) subscriber.BufferedInMemory();
                else subscriber.SendInline();  // the default anyway; said out loud
                opts.Services.AddDbContext<OrdersDb>(x => x.UseNpgsql(postgres));
            }
        });
        return builder.Build();
    }

    // One "request": insert one order and publish OrderPlaced for it. With the outbox both go in one transaction;
    // without it the order is committed first and the message is published after, the usual "save, then publish".
    public static async Task PlaceOrderAsync(IServiceProvider services, SendMode mode, Guid id)
    {
        using var scope = services.CreateScope();
        if (mode == SendMode.DurableOutbox)
        {
            var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<OrdersDb>>();
            outbox.DbContext.Orders.Add(new Order { Id = id, PlacedAt = DateTimeOffset.UtcNow });
            await outbox.PublishAsync(new OrderPlaced(id));
            await outbox.SaveChangesAndFlushMessagesAsync();
        }
        else
        {
            var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();
            db.Orders.Add(new Order { Id = id, PlacedAt = DateTimeOffset.UtcNow });
            await db.SaveChangesAsync();
            var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
            await bus.PublishAsync(new OrderPlaced(id));
        }
    }

    public static async Task CreateOrdersTableAsync(string postgres)
    {
        await using var conn = new NpgsqlConnection(postgres);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("create table if not exists orders (id uuid primary key, placed_at timestamptz not null)", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    public static async Task<long> ScalarAsync(string postgres, string sql)
    {
        await using var conn = new NpgsqlConnection(postgres);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync() ?? 0L);
    }

    public static Task<long> OrdersAsync(string postgres) => ScalarAsync(postgres, "select count(*) from orders");

    public static async Task<long> OutgoingAsync(string postgres)
    {
        try { return await ScalarAsync(postgres, $"select count(*) from {Schema}.wolverine_outgoing_envelopes"); }
        catch (PostgresException e) when (e.SqlState == "42P01") { return -1; }  // no outbox table (non-durable modes)
    }

    // "owner 0: 100, owner 123456: 100": who owns the outbox rows. 0 means any node may pick them up.
    public static async Task<string> OutgoingByOwnerAsync(string postgres)
    {
        await using var conn = new NpgsqlConnection(postgres);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"select owner_id, count(*) from {Schema}.wolverine_outgoing_envelopes group by owner_id order by owner_id", conn);
        var parts = new List<string>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync()) parts.Add($"owner {r.GetInt32(0)}: {r.GetInt64(1)}");
        return parts.Count == 0 ? "empty" : string.Join(", ", parts);
    }

    public static async Task<string> NodesAsync(string postgres)
    {
        await using var conn = new NpgsqlConnection(postgres);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"select node_number, round(extract(epoch from now() - health_check))::int from {Schema}.wolverine_nodes order by node_number", conn);
        var parts = new List<string>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync()) parts.Add($"node {r.GetInt32(0)} (health check {r.GetInt32(1)} s ago)");
        return parts.Count == 0 ? "none" : string.Join(", ", parts);
    }

    // Ready messages in the queue, through a short-lived connection (the broker may have just come back).
    public static async Task<long> QueueDepthAsync(string amqp)
    {
        try
        {
            var factory = new ConnectionFactory { Uri = new Uri(amqp), AutomaticRecoveryEnabled = false };
            await using var conn = await factory.CreateConnectionAsync();
            await using var ch = await conn.CreateChannelAsync();
            var ok = await ch.QueueDeclarePassiveAsync(Queue);
            return ok.MessageCount;
        }
        catch (Exception) { return -1; }
    }

    // The consumer: take every message off the queue and count them by OrderId.
    public static async Task<Dictionary<Guid, int>> DrainAsync(string amqp)
    {
        var counts = new Dictionary<Guid, int>();
        var factory = new ConnectionFactory { Uri = new Uri(amqp) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        while (await ch.BasicGetAsync(Queue, autoAck: true) is { } msg)
        {
            using var doc = JsonDocument.Parse(msg.Body);
            var id = doc.RootElement.EnumerateObject().First(p => p.Name.Equals("OrderId", StringComparison.OrdinalIgnoreCase)).Value.GetGuid();
            counts[id] = counts.GetValueOrDefault(id) + 1;
        }
        return counts;
    }

    public static string Short(string s) { s = s.Split('\n')[0].Trim(); return s.Length > 140 ? s[..140] + "..." : s; }
}

// Warnings and errors, plus Wolverine's circuit breaker and recovery lines, stamped with a test clock.
public sealed class LogCollector(Stopwatch clock) : ILoggerProvider
{
    public readonly ConcurrentQueue<string> Warnings = new();
    public readonly ConcurrentQueue<string> Interesting = new();
    public Stopwatch Clock { get; set; } = clock;
    public int Discarded;  // JasperFx RetryBlock (used by Wolverine's inline sender): "Discarding message {Message} after {Attempts} attempts"
    public int Errors;

    public ILogger CreateLogger(string categoryName) => new Logger(this);
    public void Dispose() { }

    sealed class Logger(LogCollector owner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel is >= LogLevel.Information and < LogLevel.None;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel)) return;
            var message = formatter(state, exception);
            var line = $"{logLevel} {Shop.Short(message)}{(exception is null ? "" : $" ({exception.GetType().Name})")}@{owner.Clock.Elapsed.TotalSeconds:0.0}s";
            if (logLevel >= LogLevel.Warning) owner.Warnings.Enqueue(line);
            if (logLevel >= LogLevel.Error) Interlocked.Increment(ref owner.Errors);
            if (message.StartsWith("Discarding message")) Interlocked.Increment(ref owner.Discarded);
            else if (message.StartsWith("Sending agent for") || message.Contains("ircuit") || message.Contains("Recovered") || message.Contains("Ejected") ||
                message.Contains("Resuming") || message.Contains("Releas") || message.Contains("iscard") ||
                message.Contains("leader", StringComparison.OrdinalIgnoreCase))
                owner.Interesting.Enqueue(line);
        }
    }
}
