using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace SampleReview.Tests;

public class F4_VisibilityTests : ReviewTest
{
    [Fact]
    public async Task A_stuck_outbox_is_reported_by_a_health_check()
    {
        var metrics = new ConcurrentDictionary<string, bool>();
        using var listener = new MeterListener { InstrumentPublished = (instrument, _) => metrics[$"{instrument.Meter.Name}/{instrument.Name}"] = true };
        listener.Start();

        await using var app = NewReplica(web =>
        {
            web.UseSetting("Monitoring:OutboxAgeDegraded", "00:00:05"); // both settings exist only after the fix
            web.UseSetting("Monitoring:RefreshInterval", "00:00:01");
        });
        var http = app.CreateClient();
        await WarmUpAsync(http);
        Assert.True(await WithinAsync(20, async () => await HealthAsync(app.Services) is null or HealthStatus.Healthy),
            "The service is not healthy before the outage");

        await Kafka.PauseAsync();
        await PlaceAsync(http, Guid.NewGuid());
        await Task.Delay(TimeSpan.FromSeconds(10)); // the order waits in the outbox
        var health = await HealthAsync(app.Services);
        await Kafka.UnpauseAsync();

        var related = metrics.Keys.Where(m => new[] { "order", "outbox", "kafka", "lag", "dead" }.Any(word => m.Contains(word, StringComparison.OrdinalIgnoreCase)));
        Assert.True(health is HealthStatus.Degraded or HealthStatus.Unhealthy,
            $"Finding F4: an order has been stuck in the outbox for 10 seconds. Health check: {health?.ToString() ?? "none"}. " +
            $"Metrics about orders, the outbox, Kafka, lag or dead letters: {string.Join(", ", related.DefaultIfEmpty("none"))}");
    }

    private static async Task<HealthStatus?> HealthAsync(IServiceProvider services) =>
        services.GetService<HealthCheckService>() is { } checks ? (await checks.CheckHealthAsync()).Status : null;
}
