using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Orders.Api.Messaging;

public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "orders";
    public string ConsumerGroup { get; set; } = "order-summaries";
    public int Partitions { get; set; } = 3;

    /// <summary>
    /// false: the relay waits for each delivery report before producing the next message (one broker round trip per message).
    /// true: the relay hands the whole batch to the producer and then waits for all delivery reports, so librdkafka
    /// can pack many messages into one request. See KafkaPublisher.PublishManyAsync for what that costs.
    /// </summary>
    public bool PipelinedPublish { get; set; } = false;

    /// <summary>
    /// librdkafka linger.ms: how long the producer waits to fill a batch before sending (librdkafka default: 5).
    /// null = 0 for the sequential relay, which awaits every message and so has nothing to batch: with the default
    /// 5 ms it paid 5 ms per message (under 200 msg/s instead of 2,400 to 5,400, see "Relay throughput" in the README);
    /// null = librdkafka default when pipelined.
    /// </summary>
    public double? LingerMs { get; set; }

    /// <summary>Consumer max.poll.interval.ms and session.timeout.ms; null = librdkafka default (5 minutes and 45 s).
    /// The session timeout must not be the larger of the two.</summary>
    public int? MaxPollIntervalMs { get; set; }
    public int? SessionTimeoutMs { get; set; }

    /// <summary>A message whose statements time out for this long, while the database answers other queries, is dead-lettered.
    /// Until then the consumer handles no other message, whatever the partition.
    /// Make it longer than any migration that locks a table. "Answers other queries" is one select 1 after each timeout. An overloaded
    /// database can answer that too, and then healthy messages are parked: about one per instance in this time.</summary>
    public TimeSpan ParkSlowMessageAfter { get; set; } = TimeSpan.FromMinutes(15);
}

public sealed record OutboxMessage(Guid Id, Guid StreamId, string Type, string Payload);

/// <summary>The broker or the client refuses this message and always will: sending it again cannot help.</summary>
public sealed class MessageRejectedException(Guid messageId, string reason, Exception inner) : Exception(reason, inner)
{
    public Guid MessageId => messageId;
}

public interface IMessagePublisher
{
    Task PublishAsync(OutboxMessage message, CancellationToken ct);

    /// <summary>Publishes the batch in order and returns only when every message is confirmed; throws otherwise.
    /// <paramref name="confirmed"/> receives the ids from the start of the batch up to the first failure, also when this throws.
    /// After a <see cref="MessageRejectedException"/>, that is every message before the rejected one.</summary>
    async Task PublishManyAsync(IReadOnlyList<OutboxMessage> batch, ICollection<Guid> confirmed, CancellationToken ct)
    {
        foreach (var message in batch)
        {
            await PublishAsync(message, ct);
            confirmed.Add(message.Id);
        }
    }
}

public static class MessageHeaders
{
    public const string MessageId = "message-id";
    public const string Type = "type";

    public static string Read(Confluent.Kafka.Headers headers, string key) =>
        Encoding.UTF8.GetString(headers.GetLastBytes(key));
}

public sealed class KafkaPublisher : IMessagePublisher, IDisposable
{
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaPublisher>? _log;
    private IProducer<string, string> _producer;
    private FatalFlag _fatal;
    private bool _topicExists;

    // One per producer, so a late error of an old producer cannot hide or fake an error of the new one.
    private sealed class FatalFlag { public volatile bool Raised; }

    public KafkaPublisher(KafkaOptions options, ILogger<KafkaPublisher>? log = null)
    {
        _options = options;
        _log = log;
        (_producer, _fatal) = Build(options, log);
    }

    private static (IProducer<string, string>, FatalFlag) Build(KafkaOptions options, ILogger? log)
    {
        var fatal = new FatalFlag();
        var producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            Acks = Acks.All,            // wait for all in-sync replicas
            EnableIdempotence = true,   // broker drops producer retries, and keeps per-partition order
            MessageTimeoutMs = 30_000,  // give up on a hanging broker after 30 s instead of the default 5 minutes;
                                        // the relay's transaction stays open while it waits
            // Pipelined only: with many messages in flight, a failed request could leave a gap (N fails, N+1 of the
            // same order is delivered). This makes librdkafka raise a fatal error instead. It is experimental, and
            // it does NOT cover messages that fail on message.timeout.ms; see PublishManyAsync for that window.
            EnableGaplessGuarantee = options.PipelinedPublish ? true : null,
            LingerMs = options.LingerMs ?? (options.PipelinedPublish ? null : 0),
        })
        // Only here is IsFatal true: the exception from ProduceAsync has the same error code without the flag.
        // Don't replace the producer in this handler: Dispose waits for the thread that runs it.
        .SetErrorHandler((_, e) =>
        {
            if (e.IsFatal) fatal.Raised = true;
            log?.Log(e.IsFatal ? LogLevel.Error : LogLevel.Warning, "Kafka producer: {Code}, fatal: {IsFatal}: {Reason}", e.Code, e.IsFatal, e.Reason);
        })
        .Build();
        return (producer, fatal);
    }

    private static Message<string, string> ToKafka(OutboxMessage m) => new()
    {
        Key = m.StreamId.ToString(), // same order -> same partition -> ordered
        Value = m.Payload,
        Headers = new Confluent.Kafka.Headers
        {
            { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(m.Id.ToString()) },
            { MessageHeaders.Type, Encoding.UTF8.GetBytes(m.Type) },
        },
    };

    public async Task PublishAsync(OutboxMessage m, CancellationToken ct) =>
        await Guard(() => SendAsync(m, ct));

    private async Task SendAsync(OutboxMessage m, CancellationToken ct)
    {
        try
        {
            await _producer.ProduceAsync(_options.Topic, ToKafka(m), ct);
        }
        catch (ProduceException<string, string> ex) when (ex.Error.Code == ErrorCode.MsgSizeTooLarge)
        {
            throw new MessageRejectedException(m.Id, ex.Error.Reason, ex);
        }
    }

    /// <summary>
    /// Pipelined mode trades a small ordering window for throughput. If the broker is unreachable for longer than
    /// message.timeout.ms, message N of an order can time out while N+1, queued a moment later, still gets through
    /// once the broker is back. The batch then fails and N is published again, after N+1. Only turn this on when the
    /// consumers can handle that (e.g. they check per-order versions), or the timeout is longer than any outage.
    /// </summary>
    public async Task PublishManyAsync(IReadOnlyList<OutboxMessage> batch, ICollection<Guid> confirmed, CancellationToken ct)
    {
        if (!_options.PipelinedPublish)
        {
            await SendOneByOneAsync(batch);
            return;
        }

        try
        {
            await Guard(async () =>
            {
                // ProduceAsync only queues the message; librdkafka batches queued messages per partition.
                // Idempotence keeps them in order per partition even with several requests in flight.
                var deliveries = new List<Task>(batch.Count);
                foreach (var m in batch)
                {
                    deliveries.Add(SendAsync(m, ct));
                    if (deliveries[^1].IsFaulted) break; // the client itself refused it: queue nothing behind it
                }

                try { await Task.WhenAll(deliveries); }
                catch { /* rethrown below */ }
                foreach (var m in batch.Take(deliveries.TakeWhile(d => d.IsCompletedSuccessfully).Count())) confirmed.Add(m.Id);

                // A refusal ends the producer, and messages of other partitions then fail with other errors, often earlier
                // in the batch. So look for a refusal anywhere: as "just an outage" the batch would be repeated forever.
                var refusal = deliveries.FirstOrDefault(d => d.Exception?.InnerException is MessageRejectedException);
                if (refusal is not null) await refusal;
                foreach (var delivery in deliveries) await delivery; // otherwise the first failure wins
            });
        }
        catch (MessageRejectedException)
        {
            // The broker refuses a whole request, so messages that are small enough fail with the same error, and the
            // gapless guarantee then ends this producer. Send the rest one by one: that names the message to park.
            Rebuild();
            try
            {
                await SendOneByOneAsync(batch.Skip(confirmed.Count).ToList());
            }
            catch (MessageRejectedException)
            {
                Rebuild(); // the refusal ended this producer too; the next batch needs a working one
                throw;
            }
        }

        async Task SendOneByOneAsync(IEnumerable<OutboxMessage> messages)
        {
            foreach (var m in messages)
            {
                await PublishAsync(m, ct);
                confirmed.Add(m.Id);
            }
        }
    }

    // After a fatal error (e.g. the gapless guarantee tripped) the producer cannot be used again: build a new one.
    // The send that meets the error still fails. The relay's next pass comes here again, after its back-off, so a broker that
    // keeps causing the error costs one new producer per pass. Not for concurrent callers: the relay sends one batch at a time,
    // and waits for all its messages, so nothing uses the old producer when it is disposed.
    private async Task Guard(Func<Task> produce)
    {
        if (_fatal.Raised) Rebuild();
        if (!_topicExists) // the service may have started while the broker was down
        {
            await KafkaTopics.EnsureAsync(_options);
            _topicExists = true;
        }
        try
        {
            await produce();
        }
        catch (ProduceException<string, string> ex) when (ex.Error.Code == ErrorCode.Local_GaplessGuarantee) // this code is always fatal: no need to wait for the error handler
        {
            Rebuild();
            throw;
        }
    }

    private void Rebuild()
    {
        var broken = _producer;
        (_producer, _fatal) = Build(_options, _log);
        broken.Dispose();
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}

public static class KafkaTopics
{
    public static async Task EnsureAsync(KafkaOptions options)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        try
        {
            // Replication factor -1: the cluster's own default.replication.factor. With a fixed 1, losing one broker's disk loses events.
            // Kafka's default for that setting is also 1, so set it to 3 on the cluster, and min.insync.replicas
            // to 2: its default is 1, and then acks=all is satisfied by one broker's copy. A topic that exists already keeps its settings.
            await admin.CreateTopicsAsync([new TopicSpecification { Name = options.Topic, NumPartitions = options.Partitions, ReplicationFactor = -1 }],
                new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) }); // the default lets an unreachable broker hold up the start for 60 s
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code is ErrorCode.TopicAlreadyExists or ErrorCode.TopicAuthorizationFailed))
        {
            // Without the right to create topics, Kafka refuses before it looks whether the topic exists. Then somebody else has to
            // create it. If nobody did, sending fails, the relay logs that, and the orders wait in the outbox.
        }
    }
}
