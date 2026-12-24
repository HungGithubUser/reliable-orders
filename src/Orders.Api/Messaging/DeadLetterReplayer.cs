using Npgsql;
using Orders.Api.Domain;
using Orders.Api.ReadModel;

namespace Orders.Api.Messaging;

/// <summary>Topic, Partition and Offset are null if the message was parked before they were stored.</summary>
public sealed record ParkedMessage(Guid MessageId, long Seq, string Type, string Payload, string Error, DateTimeOffset FailedAt,
    string? Topic, int? Partition, long? Offset);

/// <param name="Position">Where the message that stopped the replay is in Kafka: topic/partition/offset.</param>
public sealed record ReplayResult(int Replayed, Guid? StoppedAt, string? Error, string? Position = null);

/// <summary>
/// Day-2 tooling for parked messages. After the cause is fixed (a deploy, a data fix), an operator replays one order's
/// parked messages: they are applied in the order they arrived, and replay stops at the first one that still fails,
/// so the order is never applied out of order. One exception: if a message fails only because its order is not in the read model,
/// and OrderPlaced is parked behind it, OrderPlaced is applied first. Otherwise every replay would stop at that message.
/// A message that should never be applied (a malformed one, say) is skipped.
/// Replaying is safe to repeat: the projector ignores messages it already applied.
/// </summary>
public sealed class DeadLetterReplayer(NpgsqlDataSource db, OrderSummaryProjector projector)
{
    public async Task<IReadOnlyList<ParkedMessage>> ListOpenAsync(string key, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            select message_id, parked_seq, type, payload, error, failed_at, kafka_topic, kafka_partition, kafka_offset
            from dead_letters where entity_key = $1 and resolved_at is null
            order by parked_seq
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = key });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<ParkedMessage>();
        while (await r.ReadAsync(ct))
        {
            list.Add(new ParkedMessage(r.GetGuid(0), r.GetInt64(1), r.GetString(2), r.GetString(3), r.GetString(4), r.GetFieldValue<DateTimeOffset>(5),
                r.IsDBNull(6) ? null : r.GetString(6), r.GetFieldValue<int?>(7), r.GetFieldValue<long?>(8)));
        }
        return list;
    }

    public async Task<ReplayResult> ReplayAsync(string key, CancellationToken ct)
    {
        var replayed = 0;
        while (true) // re-read each time: the consumer may park more messages for this key while we replay
        {
            var open = await ListOpenAsync(key, ct);
            var next = open.FirstOrDefault();
            if (next is null) return new ReplayResult(replayed, null, null);

            bool applied;
            try
            {
                try
                {
                    applied = await projector.HandleAsync(next.MessageId, next.Type, next.Payload, ct);
                }
                catch (OrderNotInReadModelException) when (open.FirstOrDefault(m => m.Type == nameof(OrderPlaced)) is { } placed)
                {
                    next = placed; // the event arrived before its order; it is tried again in the next round
                    applied = await projector.HandleAsync(next.MessageId, next.Type, next.Payload, ct);
                }
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                await ExecuteAsync("update dead_letters set error = $2, failed_at = now() where message_id = $1", ct, next.MessageId, $"Replay failed: {ex.Message}");
                return new ReplayResult(replayed, next.MessageId, ex.Message, next.Topic is null ? null : $"{next.Topic}/{next.Partition}/{next.Offset}");
            }

            // Not atomic with the projection on purpose: if we crash here, the next replay applies it again, and the
            // projector's processed_messages check turns that into a no-op.
            // If somebody skipped the message in the meantime, it stays "skipped": the projector did not apply it.
            // If a skip came too late, it has closed the row as replayed already; the message still counts here.
            var closed = await ExecuteAsync("update dead_letters set resolved_at = now(), resolution = 'replayed' where message_id = $1 and resolved_at is null", ct, next.MessageId) == 1;
            if (applied || closed) replayed++;
        }
    }

    /// <returns>false if there was no open parked message with this id, or if it has been applied already. In the second case it
    /// is too late to skip it, and it is closed as replayed. (A replay could not close it if it has no key.)</returns>
    public async Task<bool> SkipAsync(Guid messageId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (await ExecuteAsync(conn, "update dead_letters set resolved_at = now(), resolution = 'skipped' where message_id = $1 and resolved_at is null", ct, messageId) == 0)
            return false;
        // The id is recorded as processed too: otherwise a redelivery after the bug is fixed would apply the skipped message.
        // If it is there already, the message has been applied, by a replay or by another replica. Then "skipped" would not be true.
        var skipped = await ExecuteAsync(conn, "insert into processed_messages (consumer, message_id) values ($1, $2) on conflict do nothing", ct, OrderSummaryProjector.ConsumerName, messageId) == 1;
        if (!skipped)
            await ExecuteAsync(conn, "update dead_letters set resolution = 'replayed' where message_id = $1", ct, messageId);
        await tx.CommitAsync(ct);
        return skipped;
    }

    private async Task<int> ExecuteAsync(string sql, CancellationToken ct, params object[] args)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        return await ExecuteAsync(conn, sql, ct, args);
    }

    private static async Task<int> ExecuteAsync(NpgsqlConnection conn, string sql, CancellationToken ct, params object[] args)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var arg in args) cmd.Parameters.Add(new NpgsqlParameter { Value = arg });
        return await cmd.ExecuteNonQueryAsync(ct);
    }
}
