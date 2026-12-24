using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Configurations;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Wolverine;
using Wolverine.EntityFrameworkCore;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;

namespace D43b.Frozen;

// Copied from reliable-orders tests/Wolverine.Tests/WolverineShared.cs, plus a queue per host and UseSyncRetryBlock.
public sealed class Order { public Guid Id { get; set; } public DateTimeOffset PlacedAt { get; set; } }
public sealed record OrderPlaced(Guid OrderId);

public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.Entity<Order>(map =>
    {
        map.ToTable("orders");
        map.HasKey(x => x.Id);
        map.Property(x => x.Id).HasColumnName("id");
        map.Property(x => x.PlacedAt).HasColumnName("placed_at");
    });
}

// How one call ended: seconds until it returned or threw, and the exception (null = none).
public sealed record Call(double Seconds, Exception? Error)
{
    public static async Task<Call> TimeAsync(Func<Task> action)
    {
        var clock = Stopwatch.StartNew();
        var error = await Record.ExceptionAsync(action);
        return new Call(clock.Elapsed.TotalSeconds, error);
    }
    public override string ToString() => $"{Seconds:0.00} s, {(Error is null ? "no exception" : $"{Error.GetType().Name}: {Error.Message.Split('\n')[0]}")}";
}

public static class Shop
{
    const string Schema = "wolverine";

    // postgres null: Inline sending without a database. Otherwise the durable outbox.
    public static IHost BuildHost(string name, string? postgres, string amqp, bool confirms, bool syncRetryBlock = false)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.UseWolverine(opts =>
        {
            opts.ApplicationAssembly = typeof(Shop).Assembly;
            opts.ServiceName = name;
            opts.UseRuntimeCompilation();
            if (syncRetryBlock) opts.Durability.UseSyncRetryBlock = true;
            var rabbit = opts.UseRabbitMq(new Uri(amqp)).AutoProvision();
            if (confirms)
                rabbit.ConfigureChannelCreation(o =>
                {
                    o.PublisherConfirmationsEnabled = true;
                    o.PublisherConfirmationTrackingEnabled = true;
                });
            var subscriber = opts.PublishMessage<OrderPlaced>().ToRabbitQueue(name);
            if (postgres is null) { subscriber.SendInline(); return; }
            opts.PersistMessagesWithPostgresql(postgres, Schema);
            opts.Policies.UseDurableOutboxOnAllSendingEndpoints();
            opts.Services.AddDbContextWithWolverineIntegration<OrdersDb>(x => x.UseNpgsql(postgres), Schema);
        });
        return builder.Build();
    }

    public static async Task PublishAsync(IHost host, Guid id)
    {
        using var scope = host.Services.CreateScope();
        await scope.ServiceProvider.GetRequiredService<IMessageBus>().PublishAsync(new OrderPlaced(id));
    }

    // One request. With a timeout the caller stops waiting and the scope (with its DbContext) is disposed, as in a web request.
    // "underlying" gets the call that WaitAsync stopped waiting for.
    public static async Task PlaceOrderAsync(IHost host, Guid id, TimeSpan? timeout = null, Action<Task>? underlying = null)
    {
        using var scope = host.Services.CreateScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IDbContextOutbox<OrdersDb>>();
        outbox.DbContext.Orders.Add(new Order { Id = id, PlacedAt = DateTimeOffset.UtcNow });
        await outbox.PublishAsync(new OrderPlaced(id));
        var save = outbox.SaveChangesAndFlushMessagesAsync();
        underlying?.Invoke(save);
        await (timeout is { } t ? save.WaitAsync(t) : save);
    }

    public static async Task<string> NewDatabaseAsync(string postgres, string name)
    {
        await ScalarAsync(postgres, $"create database {name}");
        var cs = new NpgsqlConnectionStringBuilder(postgres) { Database = name }.ConnectionString;
        await ScalarAsync(cs, "create table orders (id uuid primary key, placed_at timestamptz not null)");
        return cs;
    }

    public static async Task<long> ScalarAsync(string postgres, string sql)
    {
        await using var conn = new NpgsqlConnection(postgres);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync() ?? 0L);
    }

    public static Task<long> SavedAsync(string postgres, IEnumerable<Guid> ids) =>
        ScalarAsync(postgres, $"select count(*) from orders where id in ({string.Join(",", ids.Select(i => $"'{i}'"))})");
    public static Task<long> OutboxAsync(string postgres) => ScalarAsync(postgres, $"select count(*) from {Schema}.wolverine_outgoing_envelopes");

    // Takes messages off the queue until all ids arrived or the time is up, then 3 s more to catch duplicates.
    public static async Task<Dictionary<Guid, int>> ReceiveAsync(string amqp, string queue, IReadOnlyCollection<Guid> ids, int seconds)
    {
        var counts = new Dictionary<Guid, int>();
        var clock = Stopwatch.StartNew();
        double? complete = null;
        while (clock.Elapsed.TotalSeconds < seconds && (complete is null || clock.Elapsed.TotalSeconds < complete + 3))
        {
            try
            {
                var factory = new ConnectionFactory { Uri = new Uri(amqp), AutomaticRecoveryEnabled = false };
                await using var conn = await factory.CreateConnectionAsync();
                await using var ch = await conn.CreateChannelAsync();
                while (await ch.BasicGetAsync(queue, autoAck: true) is { } msg)
                {
                    using var doc = JsonDocument.Parse(msg.Body);
                    var id = doc.RootElement.EnumerateObject().First(p => p.Name.Equals("OrderId", StringComparison.OrdinalIgnoreCase)).Value.GetGuid();
                    counts[id] = counts.GetValueOrDefault(id) + 1;
                }
            }
            catch (Exception) { }  // the broker may still be starting
            if (complete is null && ids.All(counts.ContainsKey)) complete = clock.Elapsed.TotalSeconds;
            await Task.Delay(500);
        }
        return counts;
    }
}

public static class Containers
{
    public static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    // A fixed host port, because a random one changes when the container is started again.
    public static RabbitMqContainer Rabbit() => new RabbitMqBuilder("rabbitmq:4.1-alpine").WithName($"d43b-rabbit-{Guid.NewGuid():N}")
        .WithPortBinding(FreePort(), 5672).WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 300_000_000).Build();
    public static PostgreSqlContainer Postgres() => new PostgreSqlBuilder("postgres:17-alpine").WithName($"d43b-postgres-{Guid.NewGuid():N}")
        .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 200_000_000).Build();

    // SIGKILL while still frozen: the broker never reads what is in its sockets.
    public static async Task KillAsync(RabbitMqContainer rabbit)
    {
        using var docker = TestcontainersSettings.OS.DockerEndpointAuthConfig!.GetDockerClientBuilder().Build();
        await docker.Containers.KillContainerAsync(rabbit.Id, new ContainerKillParameters { Signal = "SIGKILL" });
        for (var i = 0; i < 100; i++)
        {
            if (!(await docker.Containers.InspectContainerAsync(rabbit.Id)).State.Running) return;
            await Task.Delay(100);
        }
        Assert.Fail("the broker is still running 10 s after the kill");
    }
}
