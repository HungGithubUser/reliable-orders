using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Messaging;

namespace Orders.Tests;

/// <summary>Stuck messages show up in /health/ready and in metrics, not first in a customer complaint.</summary>
[Collection(nameof(InfrastructureCollection))]
public class ReliabilityMonitorTests(Infrastructure infra)
{
    [Fact]
    public async Task An_outbox_row_stuck_for_15_minutes_degrades_the_service_until_it_is_published()
    {
        var monitor = NewMonitor(out _);
        var stuck = Guid.NewGuid();
        await infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload, created_at) values ($1, $2, 'Stuck', '{}', now() - interval '15 minutes')", stuck, Guid.NewGuid());
        try
        {
            await monitor.RefreshAsync(default);
            var health = await monitor.CheckHealthAsync(new HealthCheckContext());
            Assert.Equal(HealthStatus.Degraded, health.Status); // not Unhealthy: the API can still accept orders
            Assert.Contains("Events are not leaving the service", health.Description);
            Assert.True((double)health.Data["outbox_oldest_unpublished_age_s"] >= 900);
        }
        finally
        {
            await infra.ExecuteAsync("update outbox set published_at = now() where id = $1", stuck);
        }

        await monitor.RefreshAsync(default);
        var after = await monitor.CheckHealthAsync(new HealthCheckContext());
        Assert.DoesNotContain("outbox row", after.Description ?? ""); // may still be Degraded by other tests' dead letters
    }

    [Fact]
    public async Task An_open_dead_letter_degrades_the_service_and_shows_in_the_metric()
    {
        var monitor = NewMonitor(out var meters);
        var id = Guid.NewGuid();
        await infra.ExecuteAsync("insert into dead_letters (message_id, type, payload, error) values ($1, 'X', '{}', 'boom')", id);
        try
        {
            await monitor.RefreshAsync(default);
            var health = await monitor.CheckHealthAsync(new HealthCheckContext());
            Assert.NotEqual(HealthStatus.Healthy, health.Status);
            Assert.Contains("dead-lettered", health.Description);

            long open = -1;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter.Scope, meters) && instrument.Name == "orders.dead_letters.open") l.EnableMeasurementEvents(instrument);
            };
            listener.SetMeasurementEventCallback<long>((_, value, _, _) => open = value);
            listener.Start();
            listener.RecordObservableInstruments();
            Assert.True(open >= 1, $"gauge reported {open}");
        }
        finally
        {
            await infra.ExecuteAsync("update dead_letters set resolved_at = now(), resolution = 'skipped' where message_id = $1", id);
        }
    }

    [Fact]
    public async Task A_monitor_that_cannot_read_the_database_reports_unhealthy()
    {
        var monitor = NewMonitor(out _); // never refreshed: as if every read since start had failed
        var health = await monitor.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, health.Status);
        Assert.Contains("Database unreadable", health.Description);
    }

    [Fact]
    public async Task Liveness_stays_up_and_readiness_reports_the_numbers_over_http()
    {
        var kafka = infra.NewKafkaOptions();
        await using var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        });
        var http = app.CreateClient();
        await app.Services.GetRequiredService<ReliabilityMonitor>().RefreshAsync(default);

        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/health/live")).StatusCode);
        var ready = await http.GetAsync("/health/ready");
        var body = await ready.Content.ReadFromJsonAsync<JsonElement>();
        var check = body.GetProperty("checks")[0];
        Assert.Equal("messaging", check.GetProperty("name").GetString());
        Assert.True(check.GetProperty("data").TryGetProperty("outbox_unpublished", out _));
    }

    private ReliabilityMonitor NewMonitor(out IMeterFactory meters)
    {
        var services = new ServiceCollection().AddMetrics().BuildServiceProvider();
        meters = services.GetRequiredService<IMeterFactory>();
        return new ReliabilityMonitor(infra.Db, TimeProvider.System, NullLogger<ReliabilityMonitor>.Instance, meters);
    }
}
