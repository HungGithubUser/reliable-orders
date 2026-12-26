using System.Runtime.ExceptionServices;
using Npgsql;

namespace Orders.Api.Messaging;

/// <summary>
/// Moves committed outbox rows to the broker. Delivery is at-least-once:
/// if the process dies after publishing but before marking the rows, they are published again.
/// That is why every consumer must be idempotent (see OrderSummaryProjector).
/// </summary>
public sealed class OutboxRelayOptions
{
    /// <summary>LISTEN for the outbox trigger's NOTIFY while idle, so new rows are published within milliseconds.</summary>
    public bool ListenForNotifications { get; set; } = true;

    /// <summary>How long to wait when idle. With notifications this is only the fallback (a lost notification, a
    /// reconnect); without them it is the polling interval, and so the typical latency.</summary>
    public TimeSpan? IdleWait { get; set; }
}

public sealed class OutboxRelay(NpgsqlDataSource db, IMessagePublisher publisher, ILogger<OutboxRelay> log, OutboxRelayOptions? options = null) : BackgroundService
{
    private readonly OutboxRelayOptions _options = options ?? new OutboxRelayOptions();
    private NpgsqlConnection? _listener;

    public const int BatchSize = 100;
    private const long RelayLockKey = 0x6F7574626F78; // "outbox"
    private const int ListenerKeepAliveSeconds = 2; // must be shorter than the idle wait: Npgsql sends none during a shorter wait

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var idle = _options.IdleWait ?? (_options.ListenForNotifications ? TimeSpan.FromSeconds(5) : TimeSpan.FromMilliseconds(200));
        var delay = TimeSpan.FromMilliseconds(200);
        try
        {
            if (_options.ListenForNotifications) await ListenAsync(ct); // before the first poll, so no commit falls in between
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
                    await Task.Delay(delay, ct); // back off while the broker is down; notifications must not cut this short
                    delay = TimeSpan.FromMilliseconds(Math.Min(delay.TotalMilliseconds * 2, 10_000));
                    continue;
                }

                await WaitForWorkAsync(idle, ct);
            }
        }
        finally
        {
            if (_listener is not null) await _listener.DisposeAsync();
        }
    }

    private async Task ListenAsync(CancellationToken ct)
    {
        try
        {
            // A firewall can drop an idle connection without telling either side; only a keepalive notices that.
            // Not pooled: this one connection stays open as long as the relay runs.
            await using var template = db.CreateConnection();
            _listener = await template.CloneWithAsync(new NpgsqlConnectionStringBuilder(db.ConnectionString)
            {
                KeepAlive = ListenerKeepAliveSeconds,
                Pooling = false,
            }.ConnectionString, ct); // the clone keeps the data source's password
            await _listener.OpenAsync(ct);
            await using var listen = new NpgsqlCommand("listen outbox", _listener);
            await listen.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            log.LogWarning(ex, "Could not LISTEN for outbox notifications; polling until the next attempt");
            if (_listener is not null) await _listener.DisposeAsync();
            _listener = null;
        }
    }

    /// <summary>Returns when a notification arrives or the idle wait is over, whichever is first. Notifications that
    /// arrived while a batch was being published are already queued on the connection, so none is missed.</summary>
    private async Task WaitForWorkAsync(TimeSpan idle, CancellationToken ct)
    {
        if (!_options.ListenForNotifications)
        {
            await Task.Delay(idle, ct);
            return;
        }
        if (_listener is null) // reconnect after a dropped connection
        {
            await ListenAsync(ct);
            if (_listener is null) await Task.Delay(idle, ct);
            return; // poll before waiting: a row that committed before LISTEN took effect sent no notification here
        }
        try
        {
            await _listener.WaitAsync(idle, ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            log.LogWarning(ex, "Outbox notification connection lost; reconnecting");
            await _listener.DisposeAsync();
            _listener = null;
        }
    }

    public async Task<int> PublishBatchAsync(int batchSize, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // Every API replica runs a relay, but only one may publish at a time: if two did, replica B could
        // publish OrderPaid while replica A is still publishing OrderPlaced for the same order.
        // The advisory lock is held until this transaction ends; a replica that does not get it skips the batch.
        // If this machine vanishes (power loss, network cut), PostgreSQL keeps the session, and so the lock, until a TCP keepalive
        // fails: after more than two hours with Linux defaults. So for this transaction it checks after 10 s, and gives up after 30 s.
        // These settings do not end a slow batch: a machine that is still there answers, however long Kafka takes.
        // The user timeout is for a machine that vanished before it acknowledged the last answer: then Linux sends no keepalives.
        // The last setting ends the transaction after 5 minutes of waiting for Kafka: for a relay that froze, because its machine still answers.
        // It also replaces a limit on the server that is too short for a batch: that would undo the marks, and the batch would be sent again, every time.
        await using (var lockCmd = new NpgsqlCommand("""
            select pg_try_advisory_xact_lock($1),
                   set_config('tcp_keepalives_idle', '10', true), set_config('tcp_keepalives_interval', '5', true), set_config('tcp_keepalives_count', '4', true),
                   set_config('tcp_user_timeout', '30000', true),
                   set_config('idle_in_transaction_session_timeout', '5min', true)
            """, conn, tx))
        {
            lockCmd.Parameters.Add(new NpgsqlParameter { Value = RelayLockKey });
            if (!(bool)(await lockCmd.ExecuteScalarAsync(ct))!) return 0;
        }

        // FOR UPDATE SKIP LOCKED stays as a second line of defence: rows are never published twice concurrently.
        var batch = new List<OutboxMessage>();
        await using (var select = new NpgsqlCommand("""
            select id, stream_id, type, payload::text
            from outbox o
            where published_at is null
              and not exists (select 1 from outbox p where p.stream_id = o.stream_id and p.parked_at is not null and p.published_at is null)
            order by seq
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

        // Publish in order and stop at the first failure, so per-order ordering survives a broker outage. The messages before
        // it are marked as published: if they were rolled back too, every attempt would send them again for as long as the failure lasts.
        // The rows behind it wait, also those of other partitions, and this throws, so that the relay backs off.
        // A message Kafka will never accept is different: waiting for it would stop every order for good. It is parked,
        // and the query above leaves out its order from then on, so that order keeps its sequence and the others flow.
        var confirmed = new List<Guid>(batch.Count);
        MessageRejectedException? rejected = null;
        ExceptionDispatchInfo? failure = null;
        try
        {
            await publisher.PublishManyAsync(batch, confirmed, ct);
        }
        catch (MessageRejectedException ex)
        {
            rejected = ex;
            log.LogError(ex, "Parking outbox row {MessageId}: Kafka will never accept it. Its order waits until the row is released", ex.MessageId);
        }
        catch (Exception ex)
        {
            failure = ExceptionDispatchInfo.Capture(ex);
        }

        // No cancellation from here on: a normal stop must not undo the marks of messages that Kafka has.
        await using (var mark = new NpgsqlCommand("update outbox set published_at = now() where id = any($1)", conn, tx))
        {
            mark.Parameters.Add(new NpgsqlParameter { Value = confirmed });
            await mark.ExecuteNonQueryAsync(CancellationToken.None);
        }
        if (rejected is not null)
        {
            await using var park = new NpgsqlCommand("update outbox set parked_at = now(), park_reason = $2 where id = $1", conn, tx);
            park.Parameters.Add(new NpgsqlParameter { Value = rejected.MessageId });
            park.Parameters.Add(new NpgsqlParameter { Value = rejected.Message });
            await park.ExecuteNonQueryAsync(CancellationToken.None);
        }

        await tx.CommitAsync(CancellationToken.None);
        failure?.Throw();
        return batch.Count; // more than zero also when the first row was parked: the rows behind it can go now
    }
}
