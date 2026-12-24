using MassTransit;
using MassTransitOutbox.Tests.SkippedOutbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using Xunit.Abstractions;
namespace Probe;
sealed class LogSink : ILoggerProvider, ILogger
{
    public ConcurrentQueue<string> Lines = new();
    public ILogger CreateLogger(string c) => this;
    public void Dispose() { }
    public IDisposable? BeginScope<T>(T s) where T : notnull => null;
    public bool IsEnabled(LogLevel l) => l >= LogLevel.Warning;
    public void Log<T>(LogLevel l, EventId i, T s, Exception? e, Func<T, Exception?, string> f)
    { if (IsEnabled(l)) Lines.Enqueue($"{l}: {f(s, e)} || {e?.GetType().Name}: {e?.Message} || {e?.InnerException?.Message}".Replace("\n", " ")); }
}
sealed class Cache() : MassTransit.EntityFrameworkCoreIntegration.SqlLockStatementProvider(null!) { public static void Clear() => TableNames.Clear(); }
[Collection(nameof(SchemaCacheCollection))]
public sealed class RequestProbe(ShopFixture shop, ITestOutputHelper output)
{
    [Theory]
    [InlineData("one-default")] [InlineData("one-off")]
    [InlineData("two-shoplast-default")] [InlineData("two-shoplast-off")]
    [InlineData("two-shopfirst-default")] [InlineData("two-shopfirst-off")]
    public async Task Run(string name)
    {
        Cache.Clear(); var log = new LogSink(); var caching = name.EndsWith("default");
        await using var app = await shop.StartAsync((services, servers) =>
        {
            services.AddSingleton<ILoggerProvider>(log);
            services.AddShopDb(servers);
            services.AddDbContext<BillingDb>(o => o.UseNpgsql(servers.Postgres));
            services.AddMassTransit(x =>
            {
                if (name.StartsWith("two-shoplast")) x.AddOutbox<BillingDb>(true, caching);
                x.AddOutbox<ShopDb>(true, caching);
                if (name.StartsWith("two-shopfirst")) x.AddOutbox<BillingDb>(true, caching);
                if (name.StartsWith("one")) x.AddOutbox<BillingDb>(false, caching);
                x.UsingRabbitMq((_, cfg) => cfg.Host(servers.RabbitMq));
            });
        });
        var ids = new List<Guid>();
        for (var i = 0; i < 3; i++) { ids.Add(await app.PlaceOrderAsync(End.Commit, (s, m) => s.GetRequiredService<IPublishEndpoint>().Publish(m))); await Task.Delay(1500); }
        await Task.Delay(15000);
        await using var scope = app.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDb>(); var b = scope.ServiceProvider.GetRequiredService<BillingDb>();
        output.WriteLine($"PROBE {name}: orders {await db.Orders.CountAsync()}/3, messages {ids.Sum(i => shop.OrderPlacedCount.GetValueOrDefault(i))}/3, waiting shop {await db.Set<MassTransit.EntityFrameworkCoreIntegration.OutboxMessage>().CountAsync()} billing {await b.Set<MassTransit.EntityFrameworkCoreIntegration.OutboxMessage>().CountAsync()}");
        foreach (var g in log.Lines.GroupBy(l => l)) output.WriteLine($"LOG {name} x{g.Count()} {g.Key[..Math.Min(500, g.Key.Length)]}");
    }
}
