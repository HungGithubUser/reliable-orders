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
            EnableAutoCommit = false,
        }).Build();

        consumer.Subscribe(options.Topic);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var result = consumer.Consume(ct);
                try
                {
                    await HandleWithRetryAsync(result, ct);
                    consumer.Commit(result);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    // Last line of defence. An exception must never stop the host, and must never skip the message:
                    // without the Seek, the next Consume would return the following message and its commit would
                    // silently move past this one.
                    log.LogError(ex, "Unexpected failure at {Position}, reading it again", result.TopicPartitionOffset);
                    consumer.Seek(result.TopicPartitionOffset);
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
            await DeadLetterAsync(IdFromPosition(result.TopicPartitionOffset), type ?? "unknown", message.Value ?? "", problem, ct);
            return;
        }

        var attempts = 0;
        var outageRetries = 0;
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
                // The database or network is unavailable. That is not the message's fault, so it is never
                // dead-lettered for it: wait and try again for as long as the outage lasts. The partition waits
                // too, which is what we want while the dependency is down. Consumer lag is the alert.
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
                await DeadLetterAsync(messageId, type, message.Value, ex.Message, ct);
                return;
            }
        }
    }

    /// <summary>Failures of the infrastructure, not of the message: connection refused or reset, timeouts, failover.</summary>
    private static bool IsTransient(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        TimeoutException => true,
        _ => ex.InnerException is { } inner && IsTransient(inner),
    };

    private static bool TryReadHeaders(Headers? headers, out Guid messageId, [NotNullWhen(true)] out string? type, out string problem)
    {
        messageId = Guid.Empty;
        type = headers is not null && headers.TryGetLastBytes(MessageHeaders.Type, out var t) ? Encoding.UTF8.GetString(t) : null;
        if (headers is null || !headers.TryGetLastBytes(MessageHeaders.MessageId, out var id))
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

    private async Task DeadLetterAsync(Guid messageId, string type, string payload, string error, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "insert into dead_letters (message_id, type, payload, error) values ($1, $2, $3, $4) on conflict do nothing");
        cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = type });
        cmd.Parameters.Add(new NpgsqlParameter { Value = payload });
        cmd.Parameters.Add(new NpgsqlParameter { Value = error });
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
