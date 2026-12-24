using Npgsql;
using Orders.Api.ReadModel;

namespace Orders.Api.Messaging;

/// <summary>Applies the parked messages of one order (the Kafka key) in the order they arrived, after the cause is repaired.
/// Safe to repeat: the projector ignores messages it already applied.</summary>
public sealed class DeadLetterReplayer(NpgsqlDataSource db, OrderSummaryProjector projector)
{
    public async Task<bool> HasOpenAsync(string? key, CancellationToken ct)
    {
        if (key is null) return false;
        await using var cmd = db.CreateCommand("select exists (select 1 from dead_letters where key = $1 and replayed_at is null)");
        cmd.Parameters.Add(new NpgsqlParameter { Value = key });
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Stops with an exception at the first message that still fails, so nothing is applied out of order.</summary>
    public async Task<int> ReplayAsync(string key, CancellationToken ct)
    {
        for (var replayed = 0; ; replayed++)
        {
            if (await NextAsync(key, ct) is not { } next) return replayed;
            await projector.HandleAsync(next.Id, next.Type, next.Payload, ct);
            await using var close = db.CreateCommand("update dead_letters set replayed_at = now() where message_id = $1");
            close.Parameters.Add(new NpgsqlParameter { Value = next.Id });
            await close.ExecuteNonQueryAsync(ct);
        }
    }

    private async Task<(Guid Id, string Type, string Payload)?> NextAsync(string key, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            select message_id, type, payload
            from dead_letters
            where key = $1 and replayed_at is null
            order by "offset"
            limit 1
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = key });
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? (reader.GetGuid(0), reader.GetString(1), reader.GetString(2)) : null;
    }
}
