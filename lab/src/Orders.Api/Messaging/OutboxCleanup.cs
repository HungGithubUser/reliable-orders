using Npgsql;

namespace Orders.Api.Messaging;

/// <summary>
/// Deletes outbox rows that were published longer ago than the retention period.
/// Without it the table only grows; the partial index keeps the relay fast, but storage and vacuum do not stay free.
/// Rows are deleted in small batches so no single statement holds many locks or writes a huge WAL burst.
/// Unpublished rows are never touched, however old they are: an old unpublished row is an alert, not garbage.
///
/// It also deletes old processed-message ids. Those must outlive every way a message can come back: broker
/// redelivery, a consumer group reset to the earliest offset, a manual replay. Kafka keeps messages for 7 days by
/// default (retention.ms), but deletes whole segments, and a segment stays open for up to 7 more days (segment.ms): on a
/// quiet topic a message can live for 14 days. 21 days leaves a margin; raise it if your topics keep data longer.
/// </summary>
public sealed class OutboxCleanup(NpgsqlDataSource db, ILogger<OutboxCleanup> log) : BackgroundService
{
    public static readonly TimeSpan Retention = TimeSpan.FromDays(7); // long enough to investigate "was it sent?"
    public static readonly TimeSpan ProcessedRetention = TimeSpan.FromDays(21); // must exceed topic retention + segment.ms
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
            try // on its own: a failing outbox cleanup must not let this table grow without bound
            {
                var ids = await DeleteProcessedBeforeAsync(DateTimeOffset.UtcNow - ProcessedRetention, ct);
                if (ids > 0) log.LogInformation("Cleanup deleted {Count} processed-message ids", ids);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning(ex, "Processed-message cleanup failed; trying again on the next tick");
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

    public async Task<int> DeleteProcessedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        var total = 0;
        while (true)
        {
            await using var cmd = db.CreateCommand("""
                delete from processed_messages
                where (consumer, message_id) in (
                    select consumer, message_id from processed_messages
                    where processed_at < $1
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
