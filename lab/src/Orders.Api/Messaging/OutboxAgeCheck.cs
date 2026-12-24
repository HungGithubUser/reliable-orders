using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;

namespace Orders.Api.Messaging;

/// <summary>Degraded while the oldest unpublished outbox row is too old: the relay is stuck or the broker is down.
/// Not Unhealthy: the API still accepts orders, and a 503 would take every replica out of the load balancer.</summary>
public sealed class OutboxAgeCheck(NpgsqlDataSource db, IConfiguration config) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        var limit = config.GetValue("Monitoring:OutboxAgeDegraded", TimeSpan.FromMinutes(2));
        await using var cmd = db.CreateCommand(
            "select coalesce(extract(epoch from now() - min(created_at)), 0)::float8 from outbox where published_at is null");
        var age = TimeSpan.FromSeconds((double)(await cmd.ExecuteScalarAsync(ct))!);
        return age > limit
            ? HealthCheckResult.Degraded($"The oldest unpublished outbox row is {age.TotalSeconds:F0} s old")
            : HealthCheckResult.Healthy();
    }
}
