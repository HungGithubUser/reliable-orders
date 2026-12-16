using Npgsql;

namespace Orders.Api.Messaging;

/// <summary>
/// Deletes outbox rows that were published longer ago than the retention period.
/// Without it the table only grows; the partial index keeps the relay fast, but storage and vacuum do not stay free.
/// Rows are deleted in small batches so no single statement holds many locks or writes a huge WAL burst.
/// Unpublished rows are never touched, however old they are: an old unpublished row is an alert, not garbage.
/// </summary>
public sealed class OutboxCleanup(NpgsqlDataSource db, ILogger<OutboxCleanup> log) : BackgroundService
{
    public static readonly TimeSpan Retention = TimeSpan.FromDays(7); // long enough to investigate "was it sent?"
    private const int BatchSize = 1_000;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMinutes(10));
        do
        {
            try
            {
                var deleted = await DeletePublishedBeforeAsync(DateTimeOffset.UtcNow - Retention, ct);
                if (deleted > 0) log.LogInformation("Outbox cleanup deleted {Count} published rows", deleted);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning(ex, "Outbox cleanup failed; trying again on the next tick");
            }
        } while (await timer.WaitForNextTickAsync(ct));
    }

    public async Task<int> DeletePublishedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        var total = 0;
        while (true)
        {
            await using var cmd = db.CreateCommand("""
                delete from outbox
                where id in (
                    select id from outbox
                    where published_at is not null and published_at < $1
                    limit $2
                    for update skip locked)
                """);
            cmd.Parameters.Add(new NpgsqlParameter { Value = cutoff });
            cmd.Parameters.Add(new NpgsqlParameter { Value = BatchSize });
            var deleted = await cmd.ExecuteNonQueryAsync(ct);
            total += deleted;
            if (deleted < BatchSize) return total;
        }
    }
}
