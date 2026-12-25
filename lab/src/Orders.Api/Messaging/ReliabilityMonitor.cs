using System.Diagnostics.Metrics;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;

namespace Orders.Api.Messaging;

public sealed class ReliabilityMonitorOptions
{
    public TimeSpan RefreshInterval { get; set; } = TimeSpan.FromSeconds(10);
    /// <summary>The oldest unpublished outbox row is older than this: the relay is slow or the broker is down.</summary>
    public TimeSpan OutboxAgeDegraded { get; set; } = TimeSpan.FromMinutes(2);
    /// <summary>Older than this: events are not leaving the service. Page someone. Still only Degraded: the API accepts
    /// orders without the broker, and Unhealthy would take every replica out of the load balancer.</summary>
    public TimeSpan OutboxAgeStuck { get; set; } = TimeSpan.FromMinutes(10);
    /// <summary>Messages wait in a partition and its committed offset has not moved for this long: the consumer is stuck or gone.
    /// Keep it well above the consumer's session timeout (45 s) plus its commit interval (5 s): after a crash, nothing moves for that long.</summary>
    public TimeSpan ConsumerStuckAfter { get; set; } = TimeSpan.FromMinutes(5);
    /// <summary>Numbers older than this say nothing about now: three readings failed.</summary>
    public TimeSpan StaleAfter => RefreshInterval * 3 + TimeSpan.FromSeconds(5);
}

/// <summary>
/// The numbers that tell you messages are stuck before a customer does: unpublished outbox rows and the age of the
/// oldest one, rows that Kafka refused, and dead letters nobody has replayed or skipped. Read every few seconds into a snapshot, which
/// both the metrics (System.Diagnostics.Metrics, meter "Orders.Reliability") and the /health check report,
/// so a scrape or a probe never runs a query of its own.
/// </summary>
public sealed class ReliabilityMonitor : BackgroundService, IHealthCheck
{
    public const string MeterName = "Orders.Reliability";
    public sealed record Snapshot(long Unpublished, TimeSpan OldestUnpublishedAge, long Parked, long OpenDeadLetters, bool ReadOnly, DateTimeOffset ReadAt);

    private readonly NpgsqlDataSource _db;
    private readonly ReliabilityMonitorOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger<ReliabilityMonitor> _log;
    private volatile Snapshot? _snapshot;

    public ReliabilityMonitor(NpgsqlDataSource db, TimeProvider time, ILogger<ReliabilityMonitor> log, IMeterFactory meters, ReliabilityMonitorOptions? options = null)
    {
        _db = db;
        _time = time;
        _log = log;
        _options = options ?? new ReliabilityMonitorOptions();
        // No measurement while the numbers are unknown: the last ones, or a 0, would look like a healthy outbox during an outage.
        var meter = meters.Create(MeterName);
        meter.CreateObservableGauge("orders.outbox.unpublished", () => Measure(s => s.Unpublished), "{message}", "Outbox rows not yet published to the broker");
        meter.CreateObservableGauge("orders.outbox.oldest_unpublished_age", () => Measure(s => s.OldestUnpublishedAge.TotalSeconds), "s", "Age of the oldest unpublished outbox row");
        meter.CreateObservableGauge("orders.outbox.parked", () => Measure(s => s.Parked), "{message}", "Outbox rows that Kafka refused; each holds back the later rows of its order");
        meter.CreateObservableGauge("orders.dead_letters.open", () => Measure(s => s.OpenDeadLetters), "{message}", "Dead-lettered messages not yet replayed or skipped");
    }

    public Snapshot? Current => _snapshot;

    private Snapshot? Fresh() => _snapshot is { } s && _time.GetUtcNow() - s.ReadAt <= _options.StaleAfter ? s : null;

    private IEnumerable<Measurement<T>> Measure<T>(Func<Snapshot, T> read) where T : struct =>
        Fresh() is { } s ? [new Measurement<T>(read(s))] : [];

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_options.RefreshInterval, _time);
        do
        {
            try { await RefreshAsync(ct); }
            catch (Exception ex) when (!ct.IsCancellationRequested) { _log.LogWarning(ex, "Could not read reliability numbers"); }
        } while (await timer.WaitForNextTickAsync(ct));
    }

    public async Task RefreshAsync(CancellationToken ct)
    {
        // An order with a parked row waits for an operator, not for the broker. It is counted apart: otherwise one parked row
        // would look like an outage, and hide a real one.
        await using var cmd = _db.CreateCommand("""
            with waiting as (
                select created_at from outbox o
                where published_at is null
                  and not exists (select 1 from outbox p where p.stream_id = o.stream_id and p.parked_at is not null and p.published_at is null))
            select (select count(*) from waiting),
                   (select coalesce(extract(epoch from now() - min(created_at)), 0) from waiting),
                   (select count(*) from outbox where parked_at is not null and published_at is null),
                   (select count(*) from dead_letters where resolved_at is null),
                   current_setting('transaction_read_only')::boolean -- also on when this is a standby
            """);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        _snapshot = new Snapshot(r.GetInt64(0), TimeSpan.FromSeconds((double)r.GetDecimal(1)), r.GetInt64(2), r.GetInt64(3), r.GetBoolean(4), _time.GetUtcNow());
    }

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        if (Fresh() is not { } s)
            return Task.FromResult(HealthCheckResult.Unhealthy($"Database unreadable: no reliability numbers for more than {_options.StaleAfter.TotalSeconds:F0} s"));

        var data = new Dictionary<string, object>
        {
            ["outbox_unpublished"] = s.Unpublished,
            ["outbox_oldest_unpublished_age_s"] = Math.Round(s.OldestUnpublishedAge.TotalSeconds),
            ["outbox_parked"] = s.Parked,
            ["dead_letters_open"] = s.OpenDeadLetters,
        };
        // Checked first: no new outbox row can be written, so the numbers above may look healthy while every order fails.
        if (s.ReadOnly)
            return Task.FromResult(HealthCheckResult.Unhealthy("The database is read-only: no order can be saved", data: data));
        if (s.OldestUnpublishedAge > _options.OutboxAgeStuck)
            return Task.FromResult(HealthCheckResult.Degraded($"Events are not leaving the service: the oldest unpublished outbox row is {s.OldestUnpublishedAge.TotalMinutes:F0} min old", data: data));

        var problems = new List<string>();
        if (s.OldestUnpublishedAge > _options.OutboxAgeDegraded)
            problems.Add($"the oldest unpublished outbox row is {s.OldestUnpublishedAge.TotalSeconds:F0} s old");
        if (s.Parked > 0)
            problems.Add($"{s.Parked} parked outbox row(s) hold back the later events of their orders");
        if (s.OpenDeadLetters > 0)
            problems.Add($"{s.OpenDeadLetters} dead-lettered message(s) wait for replay or skip");
        return Task.FromResult(problems.Count > 0
            ? HealthCheckResult.Degraded(string.Join("; ", problems), data: data)
            : HealthCheckResult.Healthy("Messages are flowing", data));
    }
}
