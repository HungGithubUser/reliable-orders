using System.Text.Json;
using System.Threading.Channels;
using Confluent.Kafka;
using KafkaFlow;
using KafkaFlow.Serializer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using AutoOffsetReset = Confluent.Kafka.AutoOffsetReset;

namespace KafkaFlowConsumer.Tests;

public sealed record OrderPlaced(int Number);

/// <summary>What a test chooses. Everything else is KafkaFlow's default, except the two lines in <see cref="Program.ClientConfig"/>.</summary>
public sealed record ConsumerSettings
{
    public bool PlainConfluentKafka { get; init; }              // true = PlainWorkers below instead of KafkaFlow
    public int Workers { get; init; } = 10;
    public int BufferSize { get; init; } = 100;                 // messages per worker
    public int? WorkerStopTimeoutSeconds { get; init; }         // null = KafkaFlow's default, 30 s
    public bool CooperativeSticky { get; init; }                // false = the client's default assignors (eager)
    public int HandlerMinMs { get; init; }
    public int HandlerMaxMs { get; init; }
}

/// <summary>The consumer process. It prints "start" and "done" with partition and offset for every message it handles.</summary>
public static class Program
{
    public static async Task Main(string[] args)
    {
        var (bootstrap, topic, group) = (args[0], args[1], args[2]);
        var settings = JsonSerializer.Deserialize<ConsumerSettings>(args[3])!;

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(settings);
        if (settings.PlainConfluentKafka)
            builder.Services.AddHostedService(_ => new PlainWorkers(settings, bootstrap, topic, group));
        else
            builder.Services.AddKafkaFlowHostedService(kafka => kafka.AddCluster(cluster => cluster
                .WithBrokers([bootstrap])
                .AddConsumer(consumer =>
                {
                    consumer
                        .Topic(topic)
                        .WithGroupId(group)
                        .WithWorkersCount(settings.Workers)
                        .WithBufferSize(settings.BufferSize)
                        .WithConsumerConfig(ClientConfig(settings))
                        .AddMiddlewares(middlewares => middlewares
                            .AddSingleTypeDeserializer<OrderPlaced, JsonCoreDeserializer>()
                            .AddTypedHandlers(handlers => handlers.AddHandler<OrderPlacedHandler>()));
                    if (settings.WorkerStopTimeoutSeconds is { } seconds)
                        consumer.WithWorkerStopTimeout(TimeSpan.FromSeconds(seconds));
                })));
        await builder.Build().RunAsync();
    }

    public static ConsumerConfig ClientConfig(ConsumerSettings settings) => new()
    {
        AutoOffsetReset = AutoOffsetReset.Earliest,
        SessionTimeoutMs = 10_000,                              // default 45 s; a killed consumer is replaced sooner
        PartitionAssignmentStrategy = settings.CooperativeSticky ? PartitionAssignmentStrategy.CooperativeSticky : null,
    };

    public static async Task HandleAsync(ConsumerSettings settings, int partition, long offset)
    {
        Console.WriteLine($"start {partition} {offset}");
        await Task.Delay(Random.Shared.Next(settings.HandlerMinMs, settings.HandlerMaxMs + 1));
        Console.WriteLine($"done {partition} {offset}");
    }
}

public sealed class OrderPlacedHandler(ConsumerSettings settings) : IMessageHandler<OrderPlaced>
{
    public Task Handle(IMessageContext context, OrderPlaced message) =>
        Program.HandleAsync(settings, context.ConsumerContext.Partition, context.ConsumerContext.Offset);
}

/// <summary>
/// The control without KafkaFlow: the same number of workers and the same buffers on Confluent.Kafka, and the same worker
/// for the same key. It does nothing when a rebalance happens: the workers go on with what is in their buffers.
/// Not an example to copy: each worker stores the offset it has just finished, so a crash can skip messages that
/// another worker had not finished. src/Orders.Api/Messaging/KeyedParallelConsumer.cs shows how to avoid that.
/// </summary>
public sealed class PlainWorkers(ConsumerSettings settings, string bootstrap, string topic, string group) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stop)
    {
        await Task.Yield();
        var config = Program.ClientConfig(settings);
        config.BootstrapServers = bootstrap;
        config.GroupId = group;
        config.EnableAutoOffsetStore = false;
        using var consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        consumer.Subscribe(topic);

        var buffers = Enumerable.Range(0, settings.Workers)
            .Select(_ => Channel.CreateBounded<ConsumeResult<byte[], byte[]>>(settings.BufferSize)).ToArray();
        foreach (var buffer in buffers)
            _ = Task.Run(async () =>
            {
                await foreach (var message in buffer.Reader.ReadAllAsync())
                {
                    await Program.HandleAsync(settings, message.Partition.Value, message.Offset.Value);
                    try { consumer.StoreOffset(message); }
                    catch (KafkaException) { }                  // the partition has moved to the other consumer
                }
            }, CancellationToken.None);

        while (!stop.IsCancellationRequested)
        {
            var message = consumer.Consume(stop);
            await buffers[message.Message.Key.Sum(b => b) % settings.Workers].Writer.WriteAsync(message, stop);
        }
    }
}
