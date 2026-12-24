using System.Diagnostics;
using Confluent.Kafka;
using Xunit.Abstractions;

namespace D48.KafkaTimedOut;

// When does ProduceAsync fail with "Local: Message timed out", and is the message in the topic?
// Every case has its own broker. Message "x" is sent during the fault. Messages "before" and "after" are the controls:
// the same producer sends them on the healthy broker, with the same settings, and "after" also proves that the producer
// is connected again, so that a late copy of x would be in front of it or would have had its chance.
public abstract class TimedOutTests(ITestOutputHelper output)
{
    protected enum Fault { NothingListens, Frozen, AnswersDropped, Killed }
    const string Topic = "orders";

    protected async Task RunAsync(string name, Fault fault, int? timeoutMs, int copiesAtFailure, int copiesAtEnd)
    {
        await using var broker = new Broker();
        var viaProxy = fault == Fault.AnswersDropped;
        if (fault != Fault.NothingListens) await broker.StartAsync(Topic);

        var config = new ProducerConfig { BootstrapServers = viaProxy ? $"127.0.0.1:{broker.Proxy.Port}" : broker.Direct };
        if (timeoutMs is { } ms) config.MessageTimeoutMs = ms;
        using var producer = new ProducerBuilder<Null, string>(config).SetLogHandler((_, _) => { }).Build();

        if (fault != Fault.NothingListens) await HealthyAsync(producer, name, "before");
        switch (fault)
        {
            case Fault.Frozen: await broker.PauseAsync(); break;
            case Fault.AnswersDropped: broker.Proxy.DropAnswers = true; break;
            case Fault.Killed: await broker.KillAsync(); await Task.Delay(1000); break;
        }

        var connections = broker.Proxy.Connections;
        var clock = Stopwatch.StartNew();
        var thrown = await Record.ExceptionAsync(() => producer.ProduceAsync(Topic, new Message<Null, string> { Value = "x" }).WaitAsync(TimeSpan.FromMinutes(7)));
        var seconds = clock.Elapsed.TotalSeconds;
        int? atFailure = viaProxy ? Copies(broker) : null;   // only here the broker can be read during the fault

        switch (fault)
        {
            case Fault.Frozen: await broker.UnpauseAsync(); break;
            case Fault.AnswersDropped: broker.Proxy.DropAnswers = false; break;
            default: await broker.StartAsync(Topic); break;
        }
        // A producer that comes back before the topic exists remembers "Unknown topic" for a while, so give it up to 30 tries.
        await HealthyAsync(producer, name, "after", retry: true);
        await Task.Delay(TimeSpan.FromSeconds(5));
        var atEnd = Copies(broker);

        var e = Assert.IsType<ProduceException<Null, string>>(thrown);
        output.WriteLine($"TEXT {name}: {e.GetType().FullName}: {e.Message}");
        output.WriteLine($"RESULT {name}: failed after {seconds:0.0} s, {e.Error.Code}, fatal={e.Error.IsFatal}, status={e.DeliveryResult.Status}; " +
                         $"copies of x when it failed={atFailure?.ToString() ?? "not read"}, at the end={atEnd}" + (viaProxy ? $"; new connections during the fault={broker.Proxy.Connections - connections}" : ""));

        Assert.Equal(ErrorCode.Local_MsgTimedOut, e.Error.Code);
        Assert.Equal("Local: Message timed out", e.Message);
        Assert.Equal(PersistenceStatus.NotPersisted, e.DeliveryResult.Status);
        var limit = (timeoutMs ?? 300_000) / 1000.0;
        Assert.InRange(seconds, limit - 0.1, limit + 5);
        if (viaProxy) Assert.Equal(copiesAtFailure, atFailure);
        Assert.Equal(copiesAtEnd, atEnd);
    }

    static int Copies(Broker broker) => broker.ReadTopic(Topic).Count(v => v == "x");

    async Task HealthyAsync(IProducer<Null, string> producer, string name, string value, bool retry = false)
    {
        for (var attempt = 1; ; attempt++)
        {
            var clock = Stopwatch.StartNew();
            try
            {
                var r = await producer.ProduceAsync(Topic, new Message<Null, string> { Value = value });
                output.WriteLine($"RESULT {name}, control '{value}': {r.Status} at offset {r.Offset.Value} after {clock.Elapsed.TotalSeconds:0.00} s, attempt {attempt}");
                Assert.Equal(PersistenceStatus.Persisted, r.Status);
                return;
            }
            catch (ProduceException<Null, string>) when (retry && attempt < 30) { await Task.Delay(1000); }
        }
    }
}

// One class per case: xunit runs classes side by side, and filters can pick one.
public sealed class T1(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Nothing_listens_10s() => RunAsync("T1 nothing listens, 10 s", Fault.NothingListens, 10_000, 0, 0); }

public sealed class T2(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Nothing_listens_default() => RunAsync("T2 nothing listens, default timeout", Fault.NothingListens, null, 0, 0); }

public sealed class T3(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Frozen_10s() => RunAsync("T3 frozen, 10 s", Fault.Frozen, 10_000, 0, 1); }

public sealed class T4(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Answers_dropped_10s() => RunAsync("T4 answers dropped, 10 s", Fault.AnswersDropped, 10_000, 1, 1); }

public sealed class T5(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Answers_dropped_default() => RunAsync("T5 answers dropped, default timeout", Fault.AnswersDropped, null, 1, 1); }

public sealed class T6(ITestOutputHelper o) : TimedOutTests(o)
{ [Fact] public Task Killed_10s() => RunAsync("T6 killed, 10 s", Fault.Killed, 10_000, 0, 0); }
