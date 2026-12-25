using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.InteropServices;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Orders.Api.Messaging;

namespace Flakemine.Tests;

/// <summary>
/// After a fatal error an idempotent producer refuses every message, so the relay needs a new one. The exception from
/// ProduceAsync does not say that the error is fatal: IsFatal is false there, and true only in the producer's error handler.
/// The error is injected with rd_kafka_test_fatal_error, librdkafka's own function for such tests.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class ProducerFatalErrorTests(Infrastructure infra)
{
    public static IEnumerable<object[]> Repeats => Enumerable.Range(1, 25).Select(i => new object[] { false, i });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_relay_goes_on_after_a_fatal_producer_error(bool pipelined)
    {
        await RunAsync(pipelined, async (publisher, log, _) =>
        {
            var order = Guid.NewGuid();
            await InsertAsync(order, 1);
            await WaitUntilAllPublishedAsync(log);

            for (var round = 1; round <= 3; round++) // the new producer can fail as well
            {
                var broken = ProducerOf(publisher);
                RaiseFatalError(broken);
                await InsertAsync(order, 1);
                await WaitUntilAllPublishedAsync(log);

                var replacement = ProducerOf(publisher);
                Assert.NotSame(broken, replacement);
                await InsertAsync(order, 1);
                await WaitUntilAllPublishedAsync(log);
                Assert.Same(replacement, ProducerOf(publisher)); // replaced once, not again for every batch
            }
        });
    }

    [Theory]
    [MemberData(nameof(Repeats))]
    public async Task A_fatal_error_during_a_batch_loses_nothing_and_keeps_the_order(bool pipelined, int repeat)
    {
        await RunAsync(pipelined, async (publisher, log, options) =>
        {
            await InsertAsync(Guid.NewGuid(), 1);
            await WaitUntilAllPublishedAsync(log);

            Guid[] orders = [Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()];
            var expected = orders.ToDictionary(o => o, _ => new List<Guid>());
            var failedBefore = log.Failures.Count;
            IProducer<string, string>? broken = null;
            for (var round = 1; log.Failures.Count == failedBefore; round++) // until the error really hit a batch: that takes luck, on a fast machine often many rounds
            {
                Assert.True(round <= 200, "The error never arrived during a batch");
                foreach (var o in orders) expected[o].AddRange(await InsertAsync(o, 300));
                await Task.Delay(Random.Shared.Next(5, 60));
                // An error between two batches: wait until the relay has replaced that producer, or this hits a disposed one.
                Assert.True(SpinWait.SpinUntil(() => !ReferenceEquals(ProducerOf(publisher), broken), TimeSpan.FromSeconds(20)), "The producer was not replaced");
                broken = ProducerOf(publisher);
                RaiseFatalError(broken);
                await WaitUntilAllPublishedAsync(log);
            }

            var inTopic = ReadTopic(options);
            // Messages can be there twice (at-least-once), but the first copies are complete and in order.
            foreach (var o in orders)
                Assert.Equal(expected[o], inTopic.Where(m => m.Order == o).Select(m => m.Id).Distinct());
        });
    }

    private async Task RunAsync(bool pipelined, Func<KafkaPublisher, FailureLog, KafkaOptions, Task> test)
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var options = infra.NewKafkaOptions();
        options.PipelinedPublish = pipelined;
        using var publisher = new KafkaPublisher(options);
        var log = new FailureLog();
        var relay = new OutboxRelay(infra.Db, publisher, log);
        await relay.StartAsync(default);
        try
        {
            await test(publisher, log, options);
        }
        finally
        {
            await relay.StopAsync(default);
            await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        }
    }

    private static IProducer<string, string> ProducerOf(KafkaPublisher publisher) =>
        (IProducer<string, string>)typeof(KafkaPublisher).GetField("_producer", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(publisher)!;

    private static void RaiseFatalError(IProducer<string, string> producer)
    {
        var handle = (SafeHandle)typeof(Handle).GetProperty("LibrdkafkaHandle", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(producer.Handle)!;
        // Confluent.Kafka ships several builds of librdkafka and picks one at run time: use the one it loaded.
        var library = Process.GetCurrentProcess().Modules.Cast<ProcessModule>().First(m => m.ModuleName.Contains("librdkafka")).FileName;
        var raise = Marshal.GetDelegateForFunctionPointer<TestFatalError>(NativeLibrary.GetExport(NativeLibrary.Load(library), "rd_kafka_test_fatal_error"));
        Assert.Equal(0, raise(handle.DangerousGetHandle(), (int)ErrorCode.OutOfOrderSequenceNumber, "injected by the test"));
    }

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int TestFatalError(IntPtr rk, int err, [MarshalAs(UnmanagedType.LPStr)] string reason);

    /// <summary>One statement, so the relay sees all rows at once.</summary>
    private async Task<List<Guid>> InsertAsync(Guid order, int count)
    {
        var ids = Enumerable.Range(0, count).Select(_ => Guid.NewGuid()).ToArray();
        await infra.ExecuteAsync("""
            insert into outbox (id, stream_id, type, payload)
            select id, $2, 'OrderNoted', '{}' from unnest($1) with ordinality as t(id, n) order by n
            """, ids, order);
        return [.. ids];
    }

    private async Task WaitUntilAllPublishedAsync(FailureLog log)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        long left;
        while ((left = await infra.CountAsync("select count(*) from outbox where published_at is null")) > 0)
        {
            var error = (log.Failures.LastOrDefault() as KafkaException)?.Error;
            Assert.True(DateTime.UtcNow < deadline, $"{left} rows unpublished after 20 s. The relay failed {log.Failures.Count} times, last with {error?.Code}, IsFatal={error?.IsFatal}: {error?.Reason}");
            await Task.Delay(50);
        }
    }

    private static List<(Guid Order, Guid Id)> ReadTopic(KafkaOptions options)
    {
        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers, GroupId = $"reader-{Guid.NewGuid():N}", EnablePartitionEof = true, EnableAutoCommit = false,
        }).Build();
        reader.Assign(Enumerable.Range(0, options.Partitions).Select(p => new TopicPartitionOffset(options.Topic, p, Offset.Beginning)));
        var messages = new List<(Guid, Guid)>();
        for (var ended = 0; ended < options.Partitions;)
        {
            var r = reader.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("Could not read the topic to its end");
            if (r.IsPartitionEOF) ended++;
            else messages.Add((Guid.Parse(r.Message.Key), Guid.Parse(MessageHeaders.Read(r.Message.Headers, MessageHeaders.MessageId))));
        }
        return messages;
    }

    private sealed class FailureLog : ILogger<OutboxRelay>
    {
        public ConcurrentQueue<Exception> Failures { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => true;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> formatter)
        {
            if (level == LogLevel.Warning && ex is not null) Failures.Enqueue(ex);
        }
    }
}
