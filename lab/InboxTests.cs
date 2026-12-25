using System.Collections.Concurrent;
using System.Data.Common;
using MassTransit;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
namespace Lab;

public record ShipOrder(Guid OrderId);
public record OrderShipped(Guid OrderId);
public sealed class Shipment { public long Id { get; set; } public Guid OrderId { get; set; } }
public sealed class InboxDb(DbContextOptions<InboxDb> o) : DbContext(o)
{
    public DbSet<Shipment> Shipments => Set<Shipment>();
    protected override void OnModelCreating(ModelBuilder m) { m.AddInboxStateEntity(); m.AddOutboxMessageEntity(); m.AddOutboxStateEntity(); }
}
public sealed class Run
{
    public int Copies = 1, Calls, Entered, KillsLeft, AtInsert; public bool Barrier; public string Admin = "";
    public readonly TaskCompletionSource BothAtInsert = new(TaskCreationOptions.RunContinuationsAsynchronously), All = new(TaskCreationOptions.RunContinuationsAsynchronously), Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public readonly ConcurrentQueue<string> SqlErrors = new(), Attempts = new(); public readonly ConcurrentQueue<Guid?> Events = new();
}
public sealed class ShipConsumer(InboxDb db, Run run) : IConsumer<ShipOrder>
{
    public async Task Consume(ConsumeContext<ShipOrder> context)
    {
        Interlocked.Increment(ref run.Calls); run.Started.TrySetResult();
        await run.All.Task.WaitAsync(TimeSpan.FromSeconds(60));
        await Task.Delay(2000);
        db.Shipments.Add(new Shipment { OrderId = context.Message.OrderId });
        await context.Publish(new OrderShipped(context.Message.OrderId));
        await db.SaveChangesAsync(context.CancellationToken);
    }
}
public sealed class ShippedCounter(Run run) : IConsumer<OrderShipped>
{
    public Task Consume(ConsumeContext<OrderShipped> c) { run.Events.Enqueue(c.MessageId); return Task.CompletedTask; }
}
// Records SQL errors, and closes the server side of the connection just before the first insert of an inbox row.
public sealed class SqlWatch(Run run) : DbCommandInterceptor
{
    public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command, CommandEventData e, InterceptionResult<DbDataReader> result, CancellationToken ct = default)
    {
        if (command.CommandText.Contains("INSERT INTO \"InboxState\"") && Interlocked.Decrement(ref run.KillsLeft) >= 0)
        {
            await using var c = new NpgsqlConnection(run.Admin); await c.OpenAsync(ct);
            await using var k = new NpgsqlCommand($"select pg_terminate_backend({((NpgsqlConnection)command.Connection!).ProcessID}, 5000)", c);
            run.SqlErrors.Enqueue($"[connection closed by the test: {await k.ExecuteScalarAsync(ct)}]");
        }
        // "Two copies at once": both have looked for the inbox row and found none before either inserts it.
        if (run.Barrier && command.CommandText.Contains("INSERT INTO \"InboxState\"") && Interlocked.Increment(ref run.AtInsert) is <= 2 and var n)
        {
            if (n == 2) run.BothAtInsert.TrySetResult();
            await run.BothAtInsert.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
        }
        return result;
    }
    public override Task CommandFailedAsync(DbCommand command, CommandErrorEventData e, CancellationToken ct = default)
    {
        var what = command.CommandText.Contains("FOR UPDATE") ? "lock" : command.CommandText.Contains("INSERT INTO \"InboxState\"") ? "insert inbox" : "other";
        run.SqlErrors.Enqueue($"{(e.Exception as PostgresException)?.SqlState ?? e.Exception.GetType().Name} on {what}"); return Task.CompletedTask;
    }
}
sealed class Tracker(Run run) : IFilter<ConsumeContext>
{
    public async Task Send(ConsumeContext context, IPipe<ConsumeContext> next)
    {
        var copy = context.Headers.Get<int>("copy") ?? 0;
        if (Interlocked.Increment(ref run.Entered) >= run.Copies) run.All.TrySetResult();
        if (run.Barrier) await run.All.Task.WaitAsync(TimeSpan.FromSeconds(60));
        try { await next.Send(context); run.Attempts.Enqueue($"copy {copy} try {context.GetRetryAttempt()} ok"); }
        catch (Exception ex)
        {
            var chain = new List<string>(); for (Exception? x = ex; x != null; x = x.InnerException) chain.Add(x.GetType().Name + (x is PostgresException p ? " " + p.SqlState : ""));
            var m = ex.Message.Split('\n')[0]; run.Attempts.Enqueue($"copy {copy} try {context.GetRetryAttempt()} FAILED {string.Join(" > ", chain)}: {(m.Length > 110 ? m[..110] : m)}"); throw;
        }
    }
    public void Probe(ProbeContext context) { }
}

public sealed class InboxRetryTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    public Task InitializeAsync() => Task.WhenAll(_pg.StartAsync(), _rabbit.StartAsync());
    public async Task DisposeAsync() { await _pg.DisposeAsync(); await _rabbit.DisposeAsync(); }

    [Fact]
    public async Task Inbox_with_the_retrying_strategy()
    {
        var n = 0;
        foreach (var kind in new[] { "second copy while the consumer runs", "two copies at once", "connection closed at the inbox insert" })
            foreach (var strategy in new[] { false, true })
                foreach (var messageRetry in new[] { false, true })
                    await Case(++n, kind, strategy, messageRetry);
    }

    async Task Case(int n, string kind, bool strategy, bool messageRetry)
    {
        var db = "inbox" + n; var queue = "ship" + n;
        var run = new Run { Admin = _pg.GetConnectionString(), Copies = kind.StartsWith("conn") ? 1 : 2, Barrier = kind.StartsWith("two"), KillsLeft = kind.StartsWith("conn") ? 1 : 0 };
        var cs = new NpgsqlConnectionStringBuilder(_pg.GetConnectionString()) { Database = db }.ConnectionString;
        var b = Host.CreateApplicationBuilder(); b.Logging.ClearProviders(); b.Services.AddSingleton(run);
        b.Services.AddOptions<MassTransitHostOptions>().Configure(o => { o.WaitUntilStarted = true; o.StartTimeout = TimeSpan.FromSeconds(60); });
        b.Services.AddDbContext<InboxDb>(o => o.UseNpgsql(cs, p => { if (strategy) p.EnableRetryOnFailure(); }).AddInterceptors(new SqlWatch(run)));
        b.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ShipConsumer>(); x.AddConsumer<ShippedCounter>(); x.AddEntityFrameworkOutbox<InboxDb>(o => o.UsePostgres());
            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(new Uri(_rabbit.GetConnectionString()));
                cfg.ReceiveEndpoint(queue, e =>
                {
                    e.PrefetchCount = 8; e.ConcurrentMessageLimit = 8;
                    if (messageRetry) e.UseMessageRetry(r => r.Interval(5, TimeSpan.FromMilliseconds(500)));
                    e.UseFilter(new Tracker(run)); e.UseEntityFrameworkOutbox<InboxDb>(context); e.ConfigureConsumer<ShipConsumer>(context);
                });
                cfg.ReceiveEndpoint(queue + "-shipped", e => e.ConfigureConsumer<ShippedCounter>(context));
            });
        });
        using var host = b.Build();
        using (var s = host.Services.CreateScope()) await s.ServiceProvider.GetRequiredService<InboxDb>().Database.EnsureCreatedAsync();
        await host.StartAsync();
        var id = Guid.NewGuid(); var order = Guid.NewGuid(); var bus = host.Services.GetRequiredService<IBus>();
        var endpoint = await bus.GetSendEndpoint(new Uri("queue:" + queue));
        for (var i = 1; i <= run.Copies; i++)
        {
            if (i == 2 && !run.Barrier) await run.Started.Task.WaitAsync(TimeSpan.FromSeconds(60));
            var copy = i; await endpoint.Send(new ShipOrder(order), c => { c.MessageId = id; c.Headers.Set("copy", copy); });
        }
        // Quiet: every copy has ended (ok, or its last try failed), then 8 more seconds.
        for (var t = 0; t < 600; t++)
        {
            var done = Enumerable.Range(1, run.Copies).All(c => run.Attempts.Any(a => a.StartsWith($"copy {c} ") && (a.EndsWith(" ok") || !messageRetry || a.Contains("try 5"))));
            if (done) break; await Task.Delay(100);
        }
        await Task.Delay(8000);
        int rows; using (var s = host.Services.CreateScope()) rows = await s.ServiceProvider.GetRequiredService<InboxDb>().Shipments.CountAsync();
        var ls = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "--no-table-headers", "list_queues", "name", "messages"]);
        var error = ls.Stdout.Split('\n').Select(l => l.Trim().Split('\t')).FirstOrDefault(p => p[0] == queue + "_error")?[1] ?? "0";
        await host.StopAsync();
        output.WriteLine($"RESULT inbox | {kind} | EnableRetryOnFailure {(strategy ? "on" : "off")} | UseMessageRetry {(messageRetry ? "on" : "off")} | consumer calls {run.Calls} | rows {rows} | events {run.Events.Count} (distinct {run.Events.Distinct().Count()}) | _error {error} | sql errors: {string.Join(", ", run.SqlErrors)}");
        foreach (var a in run.Attempts) output.WriteLine("  " + a);
    }
}
