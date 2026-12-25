using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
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
    public async Task A_row_that_Kafka_refused_is_reported_as_parked_not_as_an_outage()
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var monitor = NewMonitor(out var meters);
        Guid order = Guid.NewGuid(), parked = Guid.NewGuid(), heldBack = Guid.NewGuid();
        await infra.ExecuteAsync("""
            insert into outbox (id, stream_id, type, payload, created_at, parked_at)
            values ($1, $3, 'TooLarge', '{}', now() - interval '15 minutes', now()), ($2, $3, 'Later', '{}', now() - interval '14 minutes', null)
            """, parked, heldBack, order);
        try
        {
            await monitor.RefreshAsync(default);
            var health = await monitor.CheckHealthAsync(new HealthCheckContext());
            Assert.Equal(HealthStatus.Degraded, health.Status);
            Assert.DoesNotContain("Events are not leaving the service", health.Description); // the other orders are fine
            Assert.Contains("1 parked outbox row(s)", health.Description);
            Assert.Equal(0L, health.Data["outbox_unpublished"]);
            Assert.Equal(0.0, health.Data["outbox_oldest_unpublished_age_s"]); // so a real outage still shows
            Assert.Equal(1, ReadGauge(meters, "orders.outbox.parked"));
        }
        finally
        {
            await infra.ExecuteAsync("update outbox set published_at = now() where stream_id = $1", order);
        }

        await monitor.RefreshAsync(default); // published_at skips the row, so there is nothing to report any more
        Assert.DoesNotContain("parked outbox row", (await monitor.CheckHealthAsync(new HealthCheckContext())).Description ?? "");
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

            var open = ReadGauge(meters, "orders.dead_letters.open");
            Assert.True(open >= 1, $"gauge reported {open}");
        }
        finally
        {
            await infra.ExecuteAsync("update dead_letters set resolved_at = now(), resolution = 'skipped' where message_id = $1", id);
        }
    }

    [Theory]
    [InlineData(false)] // the database was never readable since the start
    [InlineData(true)]  // it was, and then it went away
    public async Task A_monitor_that_cannot_read_the_database_reports_unhealthy(bool readOnce)
    {
        await using var db = NpgsqlDataSource.Create(infra.PostgresConnectionString);
        var clock = new ManualTime();
        var monitor = new ReliabilityMonitor(db, clock, NullLogger<ReliabilityMonitor>.Instance,
            new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>());
        if (readOnce)
        {
            await monitor.RefreshAsync(default);
            Assert.NotEqual(HealthStatus.Unhealthy, (await monitor.CheckHealthAsync(new HealthCheckContext())).Status);
        }

        await db.DisposeAsync(); // every read fails from here on
        clock.Now += TimeSpan.FromSeconds(60);
        await Assert.ThrowsAnyAsync<Exception>(() => monitor.RefreshAsync(default));

        var health = await monitor.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, health.Status);
        Assert.Contains("Database unreadable", health.Description);
    }

    [Fact]
    public async Task The_metrics_have_no_value_while_the_numbers_are_unknown()
    {
        var clock = new ManualTime();
        var meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>();
        var monitor = new ReliabilityMonitor(infra.Db, clock, NullLogger<ReliabilityMonitor>.Instance, meters);
        var beforeFirstRead = ReadGauge(meters, "orders.dead_letters.open"); // -1 = no measurement

        await monitor.RefreshAsync(default);
        Assert.True(ReadGauge(meters, "orders.dead_letters.open") >= 0);
        clock.Now += TimeSpan.FromSeconds(60); // nothing could be read since

        Assert.Equal((-1L, -1L), (beforeFirstRead, ReadGauge(meters, "orders.dead_letters.open")));
    }

    private sealed class ManualTime : TimeProvider
    {
        public DateTimeOffset Now = DateTimeOffset.UtcNow;
        public override DateTimeOffset GetUtcNow() => Now;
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

    /// <summary>PostgreSQL still answers every query, but refuses all writes: a managed server whose disk is almost full, or a standby.</summary>
    [Fact]
    public async Task A_read_only_database_makes_readiness_503()
    {
        var name = $"read_only_{Guid.NewGuid():N}"; // a database of its own: the other tests keep writing to theirs
        await infra.ExecuteAsync($"create database {name}");
        var kafka = infra.NewKafkaOptions();
        await using (var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString) { Database = name }.ConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        }))
        {
            var http = app.CreateClient();
            var monitor = app.Services.GetRequiredService<ReliabilityMonitor>();
            Assert.Equal(HttpStatusCode.Accepted, await PlaceOrderAsync());
            await monitor.RefreshAsync(default);
            Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/health/ready")).StatusCode);

            await infra.ExecuteAsync($"alter database {name} set default_transaction_read_only = on");
            app.Services.GetRequiredService<NpgsqlDataSource>().Clear(); // the setting applies to new connections
            Assert.Equal(HttpStatusCode.InternalServerError, await PlaceOrderAsync());
            await monitor.RefreshAsync(default);

            var ready = await http.GetAsync("/health/ready");
            var body = await ready.Content.ReadAsStringAsync();
            Assert.True(ready.StatusCode == HttpStatusCode.ServiceUnavailable, $"Every order fails, but readiness says {(int)ready.StatusCode}: {body}");
            Assert.Contains("read-only", body);

            async Task<HttpStatusCode> PlaceOrderAsync() =>
                (await http.PutAsJsonAsync($"/orders/{Guid.NewGuid()}", new { customerId = "c-1", amount = 10m })).StatusCode;
        }
        await infra.ExecuteAsync($"drop database {name} with (force)");
    }

    private static long ReadGauge(IMeterFactory meters, string name)
    {
        long read = -1;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, meters) && instrument.Name == name) l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => read = value);
        listener.Start();
        listener.RecordObservableInstruments();
        return read;
    }

    private ReliabilityMonitor NewMonitor(out IMeterFactory meters)
    {
        var services = new ServiceCollection().AddMetrics().BuildServiceProvider();
        meters = services.GetRequiredService<IMeterFactory>();
        return new ReliabilityMonitor(infra.Db, TimeProvider.System, NullLogger<ReliabilityMonitor>.Instance, meters);
    }
}
