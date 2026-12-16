using Npgsql;

namespace Orders.Api.Messaging;

/// <summary>
/// Moves committed outbox rows to the broker. Delivery is at-least-once:
/// if the process dies after publishing but before marking the rows, they are published again.
/// That is why every consumer must be idempotent (see OrderSummaryProjector).
/// </summary>
public sealed class OutboxRelay(NpgsqlDataSource db, IMessagePublisher publisher, ILogger<OutboxRelay> log) : BackgroundService
{
    public const int BatchSize = 100;
    private const long RelayLockKey = 0x6F7574626F78; // "outbox"

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var delay = TimeSpan.FromMilliseconds(200);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                var published = await PublishBatchAsync(BatchSize, ct);
                delay = TimeSpan.FromMilliseconds(200);
                if (published > 0) continue; // drain quickly while there is a backlog
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                log.LogWarning(ex, "Outbox relay failed, retrying in {Delay}", delay);
                delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 10_000)); // back off while the broker is down
            }

            await Task.Delay(delay, ct);
        }
    }

    public async Task<int> PublishBatchAsync(int batchSize, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // Every API replica runs a relay, but only one may publish at a time: if two did, replica B could
        // publish OrderPaid while replica A is still publishing OrderPlaced for the same order.
        // The advisory lock is held until this transaction ends; a replica that does not get it skips the batch.
        await using (var lockCmd = new NpgsqlCommand("select pg_try_advisory_xact_lock($1)", conn, tx))
        {
            lockCmd.Parameters.Add(new NpgsqlParameter { Value = RelayLockKey });
            if (!(bool)(await lockCmd.ExecuteScalarAsync(ct))!) return 0;
        }

        // FOR UPDATE SKIP LOCKED stays as a second line of defence: rows are never published twice concurrently.
        var batch = new List<OutboxMessage>();
        await using (var select = new NpgsqlCommand("""
            select id, stream_id, type, payload::text
            from outbox
            where published_at is null
            order by created_at, id
            limit $1
            for update skip locked
            """, conn, tx))
        {
            select.Parameters.Add(new NpgsqlParameter { Value = batchSize });
            await using var reader = await select.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batch.Add(new OutboxMessage(reader.GetGuid(0), reader.GetGuid(1), reader.GetString(2), reader.GetString(3)));
            }
        }

        if (batch.Count == 0) return 0;

        // Publish in order; if any message fails, this throws and the whole batch stays unpublished
        // (the transaction rolls back), so per-order ordering survives a broker outage.
        // Messages that did reach Kafka are published again later: consumers deduplicate them.
        await publisher.PublishManyAsync(batch, ct);

        await using (var mark = new NpgsqlCommand("update outbox set published_at = now() where id = any($1)", conn, tx))
        {
            mark.Parameters.Add(new NpgsqlParameter { Value = batch.Select(m => m.Id).ToArray() });
            await mark.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return batch.Count;
    }
}
