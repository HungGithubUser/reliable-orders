using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;
using Npgsql;
using Orders.Api.ReadModel;

namespace Orders.Api.Messaging;

/// <summary>
/// Reads order events from Kafka and feeds the idempotent projector.
/// Offsets are committed only AFTER the handler's transaction committed,
/// so a crash means "process again" (safe, thanks to idempotency), never "lost".
/// </summary>
public sealed class OrderEventsConsumer(
    KafkaOptions options,
    OrderSummaryProjector projector,
    NpgsqlDataSource db,
    ILogger<OrderEventsConsumer> log) : BackgroundService
{
    private const int MaxAttempts = 5;

    protected override Task ExecuteAsync(CancellationToken ct) =>
        Task.Factory.StartNew(() => RunAsync(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.ConsumerGroup,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Commit after processing, without a broker round trip per message: the offset is only *stored* once the
            // message is handled, and the client commits stored offsets in the background every 5 s, on rebalance
            // and on Close. A crash replays at most those 5 s of messages; the projector deduplicates them.
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
            MaxPollIntervalMs = options.MaxPollIntervalMs,
            SessionTimeoutMs = options.SessionTimeoutMs,
        }).Build();

        consumer.Subscribe(options.Topic);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result = null;
                try
                {
                    result = consumer.Consume(ct); // inside the try: after an outage longer than max.poll.interval.ms it throws once, then rejoins the group
                    await HandleWithRetryAsync(result, ct);
                    consumer.StoreOffset(result);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested && ex is not KafkaException { Error.IsFatal: true })
                {
                    // Last line of defence. An exception must never stop the host (except a fatal Kafka error: that consumer
                    // instance cannot recover), and must never skip the message:
                    // without the Seek, the next Consume would return the following message and its stored offset would
                    // silently move past this one.
                    log.LogError(ex, "Unexpected failure at {Position}, reading it again", result?.TopicPartitionOffset);
                    try { if (result is not null) consumer.Seek(result.TopicPartitionOffset); }
                    catch (KafkaException e) when (!e.Error.IsFatal) { } // the partition was taken away: its next owner reads from the committed offset
                    await Task.Delay(TimeSpan.FromSeconds(5), ct);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task HandleWithRetryAsync(ConsumeResult<string, string> result, CancellationToken ct)
    {
        var message = result.Message;

        // Read the headers inside the error handling: a message we cannot even identify is a poison
        // message too. Throwing here would stop the whole service (BackgroundServiceExceptionBehavior.StopHost).
        if (!TryReadHeaders(message.Headers, out var messageId, out var type, out var problem))
        {
            log.LogError("Dead-lettering message at {Position}: {Problem}", result.TopicPartitionOffset, problem);
            await DeadLetterAsync(IdFromPosition(result.TopicPartitionOffset), message.Key, type ?? "unknown", message.Value, problem, result.TopicPartitionOffset, ct);
            return;
        }

        var (keyHasOpen, skippedPayload) = message.Key is null ? (false, null) : await FindDeadLettersAsync(message.Key, messageId, ct);
        if (skippedPayload == Text(message.Value)) return; // somebody skipped this message, and it stays skipped: see OpenAgain

        // Per-entity parking: if an earlier message of this order is dead-lettered and not resolved yet, applying this
        // one now would apply the order's events out of order (OrderPaid without OrderPlaced). Park it behind the
        // failed one; other orders on the partition keep flowing. DeadLetterReplayer applies them in order later.
        if (message.Key is { } key && keyHasOpen)
        {
            if (await ParkBehindOpenAsync(messageId, key, type, message.Value, result.TopicPartitionOffset, ct))
            {
                log.LogWarning("Parking {MessageId}: an earlier message of {Key} is dead-lettered", messageId, key);
                return;
            }
            if ((await FindDeadLettersAsync(key, messageId, ct)).KeyHasOpen) return; // an earlier delivery of this message parked it already
            // Otherwise a replay resolved the order's last open message since the first check: apply this one.
        }

        // A message without a key is not caught above. It is parked already if parking it took longer than max.poll.interval.ms
        // (see slowSince below): the consumer had left the group by then, so the offset was not stored and it comes again.
        if (message.Key is null && await IsParkedOrSkippedAsync(messageId, message.Value, ct)) return;

        var attempts = 0;
        var outageRetries = 0;
        DateTime? slowSince = null; // timing out since then, although the database answers
        while (true)
        {
            try
            {
                var applied = await projector.HandleAsync(messageId, type, message.Value, ct);
                if (!applied) log.LogInformation("Skipped duplicate message {MessageId}", messageId);
                return;
            }
            catch (Exception ex) when (IsTransient(ex) && !ct.IsCancellationRequested)
            {
                // The database or network is unavailable. That is not the message's fault, so it is not
                // dead-lettered for it: wait and try again for as long as the outage lasts. The partition waits
                // too, which is what we want while the dependency is down. Consumer lag is the alert.
                // One case looks the same but never ends: a message whose own statement is always too slow. The database
                // answers other queries all that time, so after a long while the message is parked like a poison message.
                slowSince = IsTimeout(ex) && await DatabaseAnswersAsync(ct) ? slowSince ?? DateTime.UtcNow : null;
                if (DateTime.UtcNow - slowSince > options.ParkSlowMessageAfter)
                {
                    log.LogError(ex, "Dead-lettering {MessageId}: it timed out for {Period} while the database answered", messageId, options.ParkSlowMessageAfter);
                    await DeadLetterAsync(messageId, message.Key, type, message.Value, $"Its statements timed out for {options.ParkSlowMessageAfter}: {ex.Message}", result.TopicPartitionOffset, ct);
                    return;
                }
                outageRetries++;
                var delay = TimeSpan.FromMilliseconds(Math.Min(200 * Math.Pow(2, Math.Min(outageRetries, 8)), 30_000));
                log.LogWarning(ex, "Dependency unavailable while handling {MessageId}, retrying in {Delay}", messageId, delay);
                await Task.Delay(delay, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                if (++attempts < MaxAttempts)
                {
                    log.LogWarning(ex, "Attempt {Attempt} failed for {MessageId}", attempts, messageId);
                    await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempts)), ct);
                    continue;
                }

                // A poison message must not block the partition forever: park it and move on.
                log.LogError(ex, "Dead-lettering {MessageId} after {Attempts} attempts", messageId, attempts);
                await DeadLetterAsync(messageId, message.Key, type, message.Value, ex.Message, result.TopicPartitionOffset, ct);
                return;
            }
        }
    }

    /// <summary>Failures of the infrastructure, not of the message: connection refused or reset, timeouts, failover.</summary>
    private static bool IsTransient(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } => true, // statement_timeout; Npgsql does not call it transient
        TimeoutException => true,
        _ => ex.InnerException is { } inner && IsTransient(inner),
    };

    private static bool IsTimeout(Exception ex) =>
        ex is TimeoutException or PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } || ex.InnerException is { } inner && IsTimeout(inner);

    private async Task<bool> DatabaseAnswersAsync(CancellationToken ct)
    {
        try
        {
            await using var cmd = db.CreateCommand("select 1");
            cmd.CommandTimeout = 5;
            await cmd.ExecuteScalarAsync(ct);
            return true;
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            return false;
        }
    }

    private static bool TryReadHeaders(Headers? headers, out Guid messageId, [NotNullWhen(true)] out string? type, out string problem)
    {
        messageId = Guid.Empty;
        // Kafka allows a header without a value (null); that is the same as no header.
        type = headers is not null && headers.TryGetLastBytes(MessageHeaders.Type, out var t) && t is not null ? Encoding.UTF8.GetString(t) : null;
        if (headers is null || !headers.TryGetLastBytes(MessageHeaders.MessageId, out var id) || id is null)
        {
            problem = $"Missing header {MessageHeaders.MessageId}";
            return false;
        }
        if (!Guid.TryParse(Encoding.UTF8.GetString(id), out messageId))
        {
            problem = $"Invalid header {MessageHeaders.MessageId}";
            return false;
        }
        if (type is null)
        {
            problem = $"Missing header {MessageHeaders.Type}";
            return false;
        }
        problem = "";
        return true;
    }

    /// <summary>A message without a usable id gets a stable one from its position, so a redelivery is not parked twice.</summary>
    private static Guid IdFromPosition(TopicPartitionOffset position) =>
        new(MD5.HashData(Encoding.UTF8.GetBytes($"{position.Topic}/{position.Partition.Value}/{position.Offset.Value}")));

    /// <summary>One query, because it runs for every message with a key.</summary>
    /// <returns>Whether a message of this key is open, and the payload that was skipped under this message id, if any. The skip is read
    /// from dead_letters because processed_messages can be emptied to rebuild the read model, and OutboxCleanup deletes its old rows.</returns>
    private async Task<(bool KeyHasOpen, string? SkippedPayload)> FindDeadLettersAsync(string key, Guid messageId, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            select exists (select 1 from dead_letters where entity_key = $1 and resolved_at is null),
                   (select payload from dead_letters where message_id = $2 and resolution = 'skipped')
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(key) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        await r.ReadAsync(ct);
        return (r.GetBoolean(0), r.IsDBNull(1) ? null : r.GetString(1));
    }

    private async Task<bool> IsParkedOrSkippedAsync(Guid messageId, string? payload, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "select exists (select 1 from dead_letters where message_id = $1 and (resolved_at is null or resolution = 'skipped' and payload = $2))");
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(payload) });
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Parks a message only while an earlier one of its order is still open. The row lock makes a replay that is
    /// resolving that one wait for this insert, and the other way round: without it, the replay could report the order
    /// done while this message is parked behind it, and nobody would replay it.</summary>
    /// <returns>false if no earlier message is open any more, or this one is parked or skipped already.</returns>
    private async Task<bool> ParkBehindOpenAsync(Guid messageId, string key, string type, string? payload, TopicPartitionOffset position, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand($"""
            insert into dead_letters (message_id, type, payload, error, entity_key, kafka_topic, kafka_partition, kafka_offset)
            select $1, $2, $3, $4, $5, $6, $7, $8
            from (select 1 from dead_letters where entity_key = $5 and resolved_at is null order by parked_seq limit 1 for update) still_open
            {OpenAgain}
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(type) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(payload) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text($"Parked behind an earlier dead-lettered message of {key}") });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(key) });
        AddPosition(cmd, position);
        return await cmd.ExecuteNonQueryAsync(ct) == 1;
    }

    // A PostgreSQL text cannot hold a NUL character, and a tombstone has no value. Neither may stop a message from being
    // parked: the partition would wait for it forever.
    private static string Text(string? s) => (s ?? "").Replace('\0', '\uFFFD');

    // A message can fail again after it was replayed: when the read model is rebuilt from the topic, for example. With "do nothing"
    // its resolved row would stay closed, and the message would be lost without an open dead letter. A new parked_seq, because
    // that is the arrival order. A skipped message stays skipped, unless the id now belongs to another message: see IdFromPosition.
    private const string OpenAgain = """
        on conflict (message_id) do update
        set type = excluded.type, payload = excluded.payload, error = excluded.error, failed_at = now(), entity_key = excluded.entity_key,
            kafka_topic = excluded.kafka_topic, kafka_partition = excluded.kafka_partition, kafka_offset = excluded.kafka_offset,
            parked_seq = default, resolved_at = null, resolution = null
        where dead_letters.resolved_at is not null
          and (dead_letters.resolution is distinct from 'skipped' or dead_letters.payload <> excluded.payload)
        """;

    private async Task DeadLetterAsync(Guid messageId, string? key, string type, string? payload, string error, TopicPartitionOffset position, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            $"insert into dead_letters (message_id, type, payload, error, entity_key, kafka_topic, kafka_partition, kafka_offset) values ($1, $2, $3, $4, $5, $6, $7, $8) {OpenAgain}");
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(type) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(payload) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = Text(error) });
        cmd.Parameters.Add(new NpgsqlParameter { Value = key is null ? DBNull.Value : Text(key) });
        AddPosition(cmd, position);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static void AddPosition(NpgsqlCommand cmd, TopicPartitionOffset position)
    {
        cmd.Parameters.Add(new NpgsqlParameter { Value = position.Topic });
        cmd.Parameters.Add(new NpgsqlParameter { Value = position.Partition.Value });
        cmd.Parameters.Add(new NpgsqlParameter { Value = position.Offset.Value });
    }
}
