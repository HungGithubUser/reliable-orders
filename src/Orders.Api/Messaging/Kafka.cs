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
}

public sealed record OutboxMessage(Guid Id, Guid StreamId, string Type, string Payload);

public interface IMessagePublisher
{
    Task PublishAsync(OutboxMessage message, CancellationToken ct);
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
    private readonly IProducer<string, string> _producer;
    private readonly string _topic;

    public KafkaPublisher(KafkaOptions options)
    {
        _topic = options.Topic;
        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            Acks = Acks.All,            // wait for all in-sync replicas
            EnableIdempotence = true,   // broker drops producer retries, and keeps per-partition order
            MessageTimeoutMs = 30_000,  // give up on a hanging broker after 30 s instead of the default 5 minutes;
                                        // the relay's transaction stays open while it waits
        }).Build();
    }

    public async Task PublishAsync(OutboxMessage m, CancellationToken ct)
    {
        await _producer.ProduceAsync(_topic, new Message<string, string>
        {
            Key = m.StreamId.ToString(), // same order -> same partition -> ordered
            Value = m.Payload,
            Headers = new Confluent.Kafka.Headers
            {
                { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(m.Id.ToString()) },
                { MessageHeaders.Type, Encoding.UTF8.GetBytes(m.Type) },
            },
        }, ct);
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
            await admin.CreateTopicsAsync([new TopicSpecification { Name = options.Topic, NumPartitions = options.Partitions, ReplicationFactor = 1 }]);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
        }
    }
}
