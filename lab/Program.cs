using System.Threading.Channels;
using Confluent.Kafka;
using KafkaFlow;
using KafkaFlow.Serializer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using AutoOffsetReset = Confluent.Kafka.AutoOffsetReset;

namespace D11.KafkaFlowTests;

public sealed record OrderMessage(int Key, int Seq);

// All settings of one consumer process. Everything not listed here is left at KafkaFlow's default.
public sealed record Settings(string Bootstrap, string Topic, string Group, string Engine = "kafkaflow", int Workers = 10, int Buffer = 100,
    int MinMs = 5, int MaxMs = 50, bool Cooperative = false, int ThrowOnSeq = -1, bool LogHandler = true,
    int WorkerStopSeconds = 0, int HostShutdownSeconds = 0)      // 0 = the default (both 30 s)
{
    public string[] ToArgs() => ["consume", System.Text.Json.JsonSerializer.Serialize(this)];
}

public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 2 || args[0] != "consume") return 0;
        var s = System.Text.Json.JsonSerializer.Deserialize<Settings>(args[1])!;
        var builder = Host.CreateApplicationBuilder();      // default host: console logging on, ShutdownTimeout 30 s
        builder.Services.AddSingleton(s);
        if (s.HostShutdownSeconds > 0) builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(s.HostShutdownSeconds));
        if (s.Engine == "kafkaflow")
            builder.Services.AddKafkaFlowHostedService(kafka =>
            {
                if (s.LogHandler) kafka.UseLogHandler<PrintingLogHandler>();
                kafka.AddCluster(cluster => cluster
                    .WithBrokers([s.Bootstrap])
                    .AddConsumer(consumer => (s.WorkerStopSeconds > 0 ? consumer.WithWorkerStopTimeout(TimeSpan.FromSeconds(s.WorkerStopSeconds)) : consumer)
                        .Topic(s.Topic)
                        .WithGroupId(s.Group)
                        .WithBufferSize(s.Buffer)
                        .WithWorkersCount(s.Workers)
                        .WithConsumerConfig(ClientConfig(s))
                        .AddMiddlewares(m => m
                            .AddSingleTypeDeserializer<OrderMessage, JsonCoreDeserializer>()
                            .AddTypedHandlers(h => h.AddHandler<OrderHandler>()))));
            });
        else if (s.Engine == "naive") builder.Services.AddHostedService<NaiveWorkers>();
        else builder.Services.AddHostedService<PlainLoop>();
        using var host = builder.Build();
        Out.Line($"versions Confluent.Kafka {typeof(ConsumerConfig).Assembly.GetName().Version}, librdkafka {Library.VersionString}, KafkaFlow {typeof(IKafkaBus).Assembly.GetName().Version}");
        await host.RunAsync();
        Out.Line("main-exit");
        return 0;
    }

    // session.timeout.ms 10 s instead of 45 s: a killed member is removed sooner. The rest is default.
    public static ConsumerConfig ClientConfig(Settings s) => new()
    {
        SessionTimeoutMs = 10_000,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        PartitionAssignmentStrategy = s.Cooperative ? PartitionAssignmentStrategy.CooperativeSticky : null,
    };

    public static async Task HandleAsync(Settings s, OrderMessage m, int partition, long offset)
    {
        Out.Event("start", partition, offset, m);
        await Task.Delay(s.MinMs == s.MaxMs ? s.MinMs : Random.Shared.Next(s.MinMs, s.MaxMs + 1));
        if (m.Seq == s.ThrowOnSeq)
        {
            Out.Event("throw", partition, offset, m);
            throw new InvalidOperationException("handler failed on purpose");
        }
        Out.Event("done", partition, offset, m);
    }
}

public static class Out
{
    private static readonly object Gate = new();
    public static void Line(string text) { lock (Gate) Console.Out.WriteLine(text); }
    public static void Event(string kind, int partition, long offset, OrderMessage m) =>
        Line($"# {kind} {partition} {offset} {m.Key} {m.Seq} {DateTime.UtcNow.Ticks}");
}

public sealed class OrderHandler(Settings s) : IMessageHandler<OrderMessage>
{
    public Task Handle(IMessageContext context, OrderMessage message) =>
        Program.HandleAsync(s, message, context.ConsumerContext.Partition, context.ConsumerContext.Offset);
}

public sealed class PrintingLogHandler : ILogHandler
{
    static void Print(string level, string message, Exception? ex = null) => Out.Line($"kflog {level} {message}{(ex is null ? "" : $": {ex.GetType().Name} {ex.Message}")}");
    public void Error(string message, Exception ex, object data) => Print("error", message, ex);
    public void Warning(string message, object data) => Print("warning", message);
    public void Warning(string message, Exception ex, object data) => Print("warning", message, ex);
    public void Info(string message, object data) => Print("info", message);
    public void Verbose(string message, object data) { }
}

// Control. The same workers, buffers and key-based choice on plain Confluent.Kafka, but each worker stores the offset of the
// message it has just finished, and nothing is drained when partitions are taken away.
public sealed class NaiveWorkers(Settings s) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stop)
    {
        await Task.Yield();
        var config = Program.ClientConfig(s);
        config.BootstrapServers = s.Bootstrap;
        config.GroupId = s.Group;
        config.EnableAutoOffsetStore = false;
        using var consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        consumer.Subscribe(s.Topic);
        var channels = Enumerable.Range(0, s.Workers).Select(_ => Channel.CreateBounded<ConsumeResult<byte[], byte[]>>(s.Buffer)).ToArray();
        foreach (var channel in channels)
            _ = Task.Run(async () =>
            {
                await foreach (var r in channel.Reader.ReadAllAsync())
                {
                    await Program.HandleAsync(s, System.Text.Json.JsonSerializer.Deserialize<OrderMessage>(r.Message.Value)!, r.Partition.Value, r.Offset.Value);
                    try { consumer.StoreOffset(r); } catch (KafkaException) { }   // Local_State after losing the partition
                }
            }, CancellationToken.None);
        try
        {
            while (true)
            {
                var r = consumer.Consume(stop);
                await channels[r.Message.Key.Sum(b => b) % s.Workers].Writer.WriteAsync(r, stop);
            }
        }
        catch (OperationCanceledException) { }
        finally { consumer.Close(); }
    }
}

// Control. One message at a time on plain Confluent.Kafka, offset stored after the handler; an exception ends the loop.
public sealed class PlainLoop(Settings s) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stop)
    {
        await Task.Yield();
        var config = Program.ClientConfig(s);
        config.BootstrapServers = s.Bootstrap;
        config.GroupId = s.Group;
        config.EnableAutoOffsetStore = false;
        using var consumer = new ConsumerBuilder<byte[], byte[]>(config).Build();
        consumer.Subscribe(s.Topic);
        try
        {
            while (true)
            {
                var r = consumer.Consume(stop);
                await Program.HandleAsync(s, System.Text.Json.JsonSerializer.Deserialize<OrderMessage>(r.Message.Value)!, r.Partition.Value, r.Offset.Value);
                consumer.StoreOffset(r);
            }
        }
        catch (OperationCanceledException) { }
        finally { consumer.Close(); }
    }
}
