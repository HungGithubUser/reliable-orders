using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.Kafka;
using Xunit.Abstractions;

namespace D43a.KafkaStopFrozen;

// kafka-consumer-sigterm-sigkill-graceful-shutdown-dotnet advises Commit() just before Close() with StoreOffset.
// What does each of the two calls cost when the broker is frozen (docker pause) at the stop?
// pending = the offset was stored after the pause, so only the stop can commit it.
// AutoCommit = false: Commit(result) after the message instead of StoreOffset, so Close has no offset to send.
public sealed class StopFrozenTests(ITestOutputHelper output)
{
    static readonly TimeSpan Freeze = TimeSpan.FromSeconds(180);

    sealed record Case(bool Paused, bool Pending, bool CommitFirst, bool AutoCommit = true);
    sealed record Call(string Outcome, double Seconds, double EndedAt);
    sealed record Result(Case Case, Call? Commit, Call Close, Call Stop, double UnpausedAt, long Committed);

    [Fact]
    public async Task Stop_a_consumer_on_a_frozen_and_on_a_healthy_broker()
    {
        var frozen = from pending in new[] { true, false } from commit in new[] { true, false } select new Case(true, pending, commit);
        var results = (await Task.WhenAll(frozen.Append(new Case(true, false, false, false)).Select(c => WithBrokerAsync([c])).Append(
            WithBrokerAsync([new(false, true, true), new(false, true, false), new(false, false, true), new(false, false, false), new(false, false, false, false)])))).SelectMany(r => r).ToList();

        foreach (var r in results)
            output.WriteLine($"RESULT {(r.Case.Paused ? "paused" : "healthy")}, {(r.Case.AutoCommit ? r.Case.Pending ? "pending" : "nothing pending" : "Commit(result) per message")}, {(r.Case.CommitFirst ? "Commit+Close" : "Close only")}: "
                + $"Commit={Show(r.Commit)}; Close={Show(r.Close)}; StopAsync={Show(r.Stop)}; unpaused at {r.UnpausedAt:F1}; committed offset at the end={r.Committed}");

        foreach (var r in results.Where(r => !r.Case.Paused))
        {
            Assert.InRange(r.Close.EndedAt, 0, 5);
            Assert.Equal("ok", r.Stop.Outcome);
            Assert.Equal(1, r.Committed);
        }
        Check(results);
    }

    static string Show(Call? c) => c is null ? "not called" : $"{c.Outcome} after {c.Seconds:F1} s (ended at {c.EndedAt:F1})";

    // The claims for the frozen broker.
    static void Check(List<Result> results)
    {
        foreach (var r in results.Where(r => r.Case.Paused))
        {
            if (r.Case.AutoCommit)
            {
                // Whether Commit() was called or not, and whether an offset was pending or not: the stop lasts as long as the freeze.
                Assert.InRange(r.Close.EndedAt, r.UnpausedAt, r.UnpausedAt + 10);
                Assert.InRange(r.Stop.EndedAt, 29, 32);
            }
            else { Assert.InRange(r.Close.Seconds, 4, 10); Assert.Equal("ok", r.Stop.Outcome); Assert.InRange(r.Stop.EndedAt, 4, 12); }   // no offset to send: only LeaveGroup, 5 s
            if (r.Case is { CommitFirst: true, Pending: true }) Assert.True(r.Commit!.EndedAt >= r.UnpausedAt && r.Close.Seconds < 10);
            if (r.Case is { CommitFirst: true, Pending: false }) Assert.True(r.Commit!.Outcome == "KafkaException Local_NoOffset" && r.Commit.Seconds < 1);
        }
    }

    static async Task<List<Result>> WithBrokerAsync(Case[] cases)
    {
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1")
            .WithName($"d43a-kafka-stop-frozen-{Guid.NewGuid():N}")
            .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 450_000_000)
            .Build();
        await kafka.StartAsync();
        var results = new List<Result>();
        foreach (var c in cases) results.Add(await RunAsync(kafka, c));
        return results;
    }

    static async Task<Result> RunAsync(KafkaContainer kafka, Case c)
    {
        var bootstrap = kafka.GetBootstrapAddress();
        var topic = $"orders-{Guid.NewGuid():N}";
        var group = $"g-{Guid.NewGuid():N}";
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = bootstrap }).Build())
            await producer.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = "0" });

        var worker = new Worker(bootstrap, topic, group, c);
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<IHostedService>(worker);
        using var host = builder.Build();                 // default HostOptions: ShutdownTimeout 30 s
        await host.StartAsync();

        await worker.Handling.Task.WaitAsync(TimeSpan.FromSeconds(90));
        var clock = Stopwatch.StartNew();
        if (c.Paused) await kafka.PauseAsync();
        var pausedAt = clock.Elapsed;
        worker.Go.SetResult();                            // the handler ends; with "pending" the offset is stored now
        await worker.Handled.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var stop = worker.Stop = Stopwatch.StartNew();
        var stopping = TimeAsync(stop, () => host.StopAsync());
        var unpausedAt = 0.0;
        if (c.Paused)
        {
            await Task.Delay(Freeze - (clock.Elapsed - pausedAt));
            unpausedAt = stop.Elapsed.TotalSeconds;
            await kafka.UnpauseAsync();
        }
        var stopCall = await stopping;
        await worker.Closed.Task.WaitAsync(TimeSpan.FromSeconds(120));

        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = bootstrap, GroupId = group }).Build();
        var committed = reader.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(60))[0].Offset.Value;
        return new Result(c, worker.CommitCall, worker.CloseCall!, stopCall, unpausedAt, committed);
    }

    static async Task<Call> TimeAsync(Stopwatch stop, Func<Task> call)
    {
        var from = stop.Elapsed.TotalSeconds;
        var outcome = "ok";
        try { await call(); }
        catch (Exception e) { outcome = e.GetType().Name; }
        return new Call(outcome, stop.Elapsed.TotalSeconds - from, stop.Elapsed.TotalSeconds);
    }

    // The loop of the post: Consume(stoppingToken), handler, StoreOffset; Commit() in its own try/catch, then Close() in finally.
    sealed class Worker(string bootstrap, string topic, string group, Case c) : BackgroundService
    {
        public readonly TaskCompletionSource Handling = New(), Go = New(), Handled = New(), Closed = New();
        public volatile Stopwatch Stop = new();
        public Call? CommitCall, CloseCall;
        static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Factory.StartNew(() => Loop(stoppingToken), TaskCreationOptions.LongRunning);

        void Loop(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig { BootstrapServers = bootstrap, GroupId = group, AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoOffsetStore = false, EnableAutoCommit = c.AutoCommit };
            if (Environment.GetEnvironmentVariable("KAFKA_DEBUG") is { Length: > 0 } debug) config.Debug = debug;
            using var consumer = new ConsumerBuilder<string, string>(config).Build();
            consumer.Subscribe(topic);
            try
            {
                while (true)
                {
                    var r = consumer.Consume(stoppingToken);
                    if (!c.AutoCommit) consumer.Commit(r);
                    else if (!c.Pending) { consumer.StoreOffset(r); consumer.Commit(); }   // committed before the pause
                    Handling.SetResult();
                    Go.Task.Wait();
                    if (c.Pending) consumer.StoreOffset(r);
                    Handled.SetResult();
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                if (c.CommitFirst) CommitCall = Time(() => consumer.Commit());
                CloseCall = Time(consumer.Close);
                Closed.SetResult();
            }
        }

        Call Time(Action call)
        {
            var from = Stop.Elapsed.TotalSeconds;
            var outcome = "ok";
            try { call(); }
            catch (KafkaException e) { outcome = $"KafkaException {e.Error.Code}"; }
            return new Call(outcome, Stop.Elapsed.TotalSeconds - from, Stop.Elapsed.TotalSeconds);
        }
    }
}
