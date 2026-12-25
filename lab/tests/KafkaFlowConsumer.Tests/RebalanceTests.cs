using Xunit.Abstractions;

namespace KafkaFlowConsumer.Tests;

/// <summary>
/// KafkaFlow 4.2.0 (Confluent.Kafka 2.8.0): a second consumer joins the group while the first one has full buffers.
/// 2,000 messages, 4 partitions. Consumer A starts; consumer B joins 8 s after A's first message. Neither is killed.
/// When both are idle, 100 more messages follow, so the output counts 2,100.
///
/// What the tests show: with cooperative-sticky, 500 ms handlers and a buffer of 100, messages on the partitions that A
/// keeps are never handled, and the group commits past them. One change is enough for a loss of zero: no second
/// consumer, a buffer of 10, or a stop timeout of 120 s. The same workers without KafkaFlow lose nothing either.
///
/// How it happens, from the 4.2.0 source: on every rebalance KafkaFlow stops all its workers, also those of partitions
/// that stay (ConsumerManager). They get the worker stop timeout, 30 s by default, to empty their buffers. Here a full
/// buffer is 100 x 500 ms = 50 s of work. What is left after the timeout (ConsumerWorkerPool) is dropped from the
/// buffers (ConsumerWorker). A partition that moves is read again from its committed offset. A partition that stays is
/// read on from where the client was, after the dropped messages.
///
/// Each class has its own broker and they run side by side. The number of lost messages differs per run.
/// </summary>
public abstract class RebalanceTests(ITestOutputHelper output) : KafkaTestBase(partitions: 4)
{
    const int Messages = 2000;
    static readonly TimeSpan SecondConsumerJoinsAfter = TimeSpan.FromSeconds(8);

    static readonly ConsumerSettings FullBuffers = new()
    {
        Workers = 10,
        BufferSize = 100,
        WorkerStopTimeoutSeconds = null,        // KafkaFlow's default, 30 s
        CooperativeSticky = true,
        HandlerMinMs = 500,
        HandlerMaxMs = 500,
    };

    public sealed class SecondConsumerJoins(ITestOutputHelper output) : RebalanceTests(output)
    {
        [Fact]
        public async Task Messages_in_full_buffers_are_never_handled_on_the_partitions_that_stay()
        {
            var lost = await RunAsync(FullBuffers);
            Assert.True(lost > 0, "every message was handled");
        }
    }

    public sealed class ControlNoSecondConsumer(ITestOutputHelper output) : RebalanceTests(output)
    {
        [Fact]
        public async Task Without_a_second_consumer_nothing_is_lost() =>
            Assert.Equal(0, await RunAsync(FullBuffers, secondConsumer: false));
    }

    public sealed class ControlSmallBuffer(ITestOutputHelper output) : RebalanceTests(output)
    {
        [Fact]
        public async Task With_a_buffer_of_10_nothing_is_lost() =>       // 10 x 500 ms = 5 s of work, less than the 30 s
            Assert.Equal(0, await RunAsync(FullBuffers with { BufferSize = 10 }));
    }

    public sealed class ControlLongStopTimeout(ITestOutputHelper output) : RebalanceTests(output)
    {
        [Fact]
        public async Task With_a_stop_timeout_of_120_seconds_nothing_is_lost() =>       // more than the 50 s of work
            Assert.Equal(0, await RunAsync(FullBuffers with { WorkerStopTimeoutSeconds = 120 }));
    }

    public sealed class ControlPlainConsumer(ITestOutputHelper output) : RebalanceTests(output)
    {
        [Fact]
        public async Task The_same_workers_on_plain_Confluent_Kafka_lose_nothing() =>       // but they handle messages twice
            Assert.Equal(0, await RunAsync(FullBuffers with { PlainConfluentKafka = true }));
    }

    /// <summary>Returns how many messages no consumer has handled, after the group has committed past them.</summary>
    async Task<int> RunAsync(ConsumerSettings settings, bool secondConsumer = true)
    {
        Produce(100);
        var a = StartConsumer(settings);
        await WaitUntilAsync(() => a.Events.Length > 0, seconds: 90);
        var join = Task.Delay(SecondConsumerJoinsAfter);
        while (Produced < Messages)             // in small lots, so that A's buffers hold messages of all four partitions
        {
            Produce(100);
            await Task.Delay(100);
        }
        await join;

        ConsumerProcess? b = null;
        if (secondConsumer)
        {
            b = StartConsumer(settings);
            await WaitUntilAsync(() => b.Events.Length > 0, seconds: 120);
        }
        await WaitUntilIdleAsync();

        // The topic stays in use: one more message per key, so that every partition gets a new commit.
        Produce(100);
        await WaitUntilIdleAsync();

        var lost = NeverHandled();
        var committed = await CommittedAsync();
        int[] partitionsOfB = b is null ? [] : [.. b.Events.Select(e => e.Partition).Distinct().Order()];
        output.WriteLine($"lost {lost.Length} of {Produced}, handled again {HandledAgain()}; " +
            $"lost per partition [{string.Join(", ", Enumerable.Range(0, 4).Select(p => lost.Count(m => m.Partition == p)))}], " +
            $"B took over [{string.Join(", ", partitionsOfB)}], committed [{string.Join(", ", committed)}] of {Produced / 4} each");

        // Not for the plain consumer: its workers store offsets out of order, so its last commit can be a little behind.
        if (!settings.PlainConfluentKafka)
        {
            Assert.All(committed, offset => Assert.Equal(Produced / 4, offset));        // so a restarted consumer begins after the lost ones
            Assert.DoesNotContain(lost, message => partitionsOfB.Contains(message.Partition));
        }
        return lost.Length;
    }
}
