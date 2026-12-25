using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Orders.Api.Messaging;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class KeyedParallelConsumerErrorTests(Infrastructure infra)
{
    [Fact]
    public async Task A_consumer_that_starts_before_its_topic_exists_reads_it_once_it_is_created()
    {
        var topic = $"keyed-{Guid.NewGuid():N}";
        var handled = new ConcurrentQueue<string>();
        var log = new ErrorLog();
        var config = new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers,
            GroupId = $"g-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            TopicMetadataRefreshIntervalMs = 1_000,     // notice the new topic soon
            TopicMetadataPropagationMaxMs = 1_000,      // report a missing topic soon, not after 30 s
        };
        using var cts = new CancellationTokenSource();
        var run = new KeyedParallelConsumer(config, topic, (r, _) => { handled.Enqueue(r.Message.Value); return Task.CompletedTask; }, log: log).RunAsync(cts.Token);
        try
        {
            await UntilAsync(() => run.IsCompleted || log.Errors.Any(e => e is ConsumeException { Error.Code: ErrorCode.UnknownTopicOrPart }), "No error about the topic");
            Assert.False(run.IsCompleted, $"The consumer stopped: {run.Exception?.InnerException?.Message}");

            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
            using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
            await producer.ProduceAsync(topic, new Message<string, string> { Key = "order-1", Value = "first" });

            await UntilAsync(() => !handled.IsEmpty, "The message was not handled");
            Assert.Equal(["first"], handled);
        }
        finally
        {
            await cts.CancelAsync();
            await Task.WhenAny(run); // does not throw: the asserts above say what went wrong
        }
    }

    private static async Task UntilAsync(Func<bool> condition, string problem)
    {
        for (var deadline = DateTime.UtcNow.AddSeconds(60); !condition(); await Task.Delay(100))
            Assert.True(DateTime.UtcNow < deadline, $"{problem} in 60 s");
    }

    private sealed class ErrorLog : ILogger<KeyedParallelConsumer>
    {
        public ConcurrentQueue<Exception> Errors { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Error && exception is not null) Errors.Enqueue(exception);
        }
    }
}
