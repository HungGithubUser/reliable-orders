using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaShutdown.Tests;

// The shutdown tests run this assembly as a child process:
// "dotnet exec KafkaShutdown.Tests.dll consume <bootstrap> <topic> <group> <auto|store|commit> <close: true|false> <handler seconds>".
// It runs a Generic Host (default HostOptions) with one BackgroundService that consumes the topic, and prints one line
// per event on stdout. The test sends it SIGTERM and, in some tests, SIGKILL. The test runner (testhost) never calls Main.
public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 7 || args[0] != "consume") return 0;
        var settings = new WorkerSettings(args[1], args[2], args[3], args[4], bool.Parse(args[5]), int.Parse(args[6]));

        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();            // stdout carries only the event lines below
        builder.Services.AddSingleton(settings);
        builder.Services.AddHostedService<ShutdownWorker>();
        using var host = builder.Build();

        var life = host.Services.GetRequiredService<IHostApplicationLifetime>();
        Out.Line($"shutdown-timeout {host.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout.TotalSeconds}");
        Out.Line($"librdkafka {Library.VersionString}");
        life.ApplicationStarted.Register(() => Out.Line("started"));
        life.ApplicationStopping.Register(() => Out.Line("stopping"));
        await host.RunAsync();
        Out.Line("main-exit");
        return 0;
    }
}

public sealed record WorkerSettings(string Bootstrap, string Topic, string Group, string Mode, bool Close, int HandlerSeconds);

/// <summary>Every line starts with the time it was written: the test can read it seconds later on a busy machine.</summary>
public static class Out
{
    private static readonly object Gate = new();
    public static void Line(string text) { lock (Gate) Console.Out.WriteLine($"{System.Diagnostics.Stopwatch.GetTimestamp()} {text}"); }
}

/// <summary>
/// The consumer as many services write it: ExecuteAsync is synchronous (no await before the loop), Consume(stoppingToken)
/// blocks, and the handler (Thread.Sleep) ignores the token. Mode "auto": EnableAutoCommit and EnableAutoOffsetStore at
/// their defaults (true). Mode "store": EnableAutoOffsetStore=false and StoreOffset after the handler. Mode "commit":
/// EnableAutoCommit=false and a synchronous Commit after the handler. Close=true calls consumer.Close() in finally;
/// Close=false only disposes the consumer (using).
/// </summary>
public sealed class ShutdownWorker(WorkerSettings s) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        stoppingToken.Register(() => Out.Line("token-cancelled"));
        var config = new ConsumerConfig
        {
            BootstrapServers = s.Bootstrap,
            GroupId = s.Group,
            ClientId = "a-worker",                   // member ids start with the client id: the range assignor gives
                                                     // the one partition to "a-worker" before "b-standby"
            AutoOffsetReset = AutoOffsetReset.Earliest,
        };
        if (s.Mode == "store") config.EnableAutoOffsetStore = false;
        if (s.Mode == "commit") config.EnableAutoCommit = false;

        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, ps) => Out.Line($"assigned [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
            .SetPartitionsRevokedHandler((_, ps) => Out.Line($"revoked [{string.Join(",", ps.Select(p => p.Partition.Value))}]"))
            .SetOffsetsCommittedHandler((_, c) => { foreach (var o in c.Offsets.Where(o => o.Offset.Value >= 0)) Out.Line($"offsets-committed {o.Offset.Value}"); })
            .SetLogHandler((_, _) => { })
            .Build();
        consumer.Subscribe(s.Topic);
        try
        {
            while (true)
            {
                var r = consumer.Consume(stoppingToken);
                Out.Line($"start {r.Offset.Value}");
                Thread.Sleep(TimeSpan.FromSeconds(s.HandlerSeconds));   // the handler ignores stoppingToken
                Out.Line($"done {r.Offset.Value}");
                if (s.Mode == "store") { consumer.StoreOffset(r); Out.Line($"stored {r.Offset.Value + 1}"); }
                if (s.Mode == "commit") { consumer.Commit(r); Out.Line($"commit-returned {r.Offset.Value + 1}"); }
            }
        }
        catch (OperationCanceledException)
        {
            Out.Line("consume-cancelled");
        }
        finally
        {
            if (s.Close) { Out.Line("close-start"); consumer.Close(); Out.Line("close-done"); }
            else Out.Line("dispose-without-close");
        }
        return Task.CompletedTask;
    }
}
