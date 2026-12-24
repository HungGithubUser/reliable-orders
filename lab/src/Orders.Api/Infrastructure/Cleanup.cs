using Npgsql;

namespace Orders.Api.Infrastructure;

/// <summary>
/// Deletes outbox rows 7 days after they were published. Unpublished rows stay, however old they are.
/// Processed ids stay for 21 days: longer than Kafka can deliver the message again. Its default retention is 7 days, plus up
/// to 7 more on a quiet topic.
/// </summary>
public sealed class Cleanup(NpgsqlDataSource db, ILogger<Cleanup> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var cmd = db.CreateCommand("""
                    delete from outbox where published_at < now() - interval '7 days';
                    delete from processed_messages where processed_at < now() - interval '21 days';
                    """);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning(ex, "Cleanup failed, trying again in an hour");
            }
            await Task.Delay(TimeSpan.FromHours(1), ct);
        }
    }
}
