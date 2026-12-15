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
                await HandleWithRetryAsync(result.Message, ct);
                consumer.Commit(result);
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

    private async Task HandleWithRetryAsync(Message<string, string> message, CancellationToken ct)
    {
        var messageId = Guid.Parse(MessageHeaders.Read(message.Headers, MessageHeaders.MessageId));
        var type = MessageHeaders.Read(message.Headers, MessageHeaders.Type);

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var applied = await projector.HandleAsync(messageId, type, message.Value, ct);
                if (!applied) log.LogInformation("Skipped duplicate message {MessageId}", messageId);
                return;
            }
            catch (Exception ex) when (attempt < MaxAttempts && !ct.IsCancellationRequested)
            {
                log.LogWarning(ex, "Attempt {Attempt} failed for {MessageId}", attempt, messageId);
                await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempt)), ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                // A poison message must not block the partition forever: park it and move on.
                log.LogError(ex, "Dead-lettering {MessageId} after {Attempts} attempts", messageId, attempt);
                await using var cmd = db.CreateCommand(
                    "insert into dead_letters (message_id, type, payload, error) values ($1, $2, $3, $4) on conflict do nothing");
                cmd.Parameters.Add(new NpgsqlParameter { Value = messageId });
                cmd.Parameters.Add(new NpgsqlParameter { Value = type });
                cmd.Parameters.Add(new NpgsqlParameter { Value = message.Value });
                cmd.Parameters.Add(new NpgsqlParameter { Value = ex.Message });
                await cmd.ExecuteNonQueryAsync(ct);
                return;
            }
        }
    }
}
