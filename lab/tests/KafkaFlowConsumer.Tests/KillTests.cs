using Xunit.Abstractions;

namespace KafkaFlowConsumer.Tests;

/// <summary>
/// KafkaFlow 4.2.0 (Confluent.Kafka 2.8.0): the consumer process is killed (SIGKILL) and started again, 12 times.
/// 24,000 messages in one partition, 10 workers, so messages finish out of offset order. KafkaFlow commits an offset only
/// when every message before it is finished. Each kill comes right after a commit: a commit that had passed an unfinished
/// message would lose that message here. Measured: nothing is lost, and messages finished after the last commit are
/// handled again.
/// </summary>
public sealed class KillTests(ITestOutputHelper output) : KafkaTestBase(partitions: 1)
{
    const int Messages = 24_000;
    const int Kills = 12;

    static readonly ConsumerSettings Settings = new()
    {
        Workers = 10,
        BufferSize = 100,
        HandlerMinMs = 5,
        HandlerMaxMs = 50,
    };

    [Fact]
    public async Task Killed_right_after_a_commit_nothing_is_lost()
    {
        Produce(Messages);
        for (var kill = 1; kill <= Kills; kill++)
        {
            var consumer = StartConsumer(Settings);
            await WaitUntilAsync(() => consumer.Events.Length > 0, seconds: 90);
            await WaitForNextCommitAsync();
            consumer.Kill();

            var committed = (await CommittedAsync())[0];
            Assert.DoesNotContain(NeverHandled(), message => message.Offset < committed);
        }
        StartConsumer(Settings);
        await WaitUntilIdleAsync();

        var (lost, again) = (NeverHandled().Length, HandledAgain());
        output.WriteLine($"{Kills} kills: lost {lost} of {Messages}, handled again {again}");
        Assert.Equal(0, lost);
        Assert.True(again > 0);                 // the kills did interrupt work
        Assert.Equal(Messages, (await CommittedAsync())[0]);
    }

    async Task WaitForNextCommitAsync()
    {
        var before = (await CommittedAsync())[0];
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while ((await CommittedAsync())[0] == before) await Task.Delay(10, timeout.Token);
    }
}
