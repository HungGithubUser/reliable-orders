using System.Diagnostics;
using Confluent.Kafka;
using Xunit.Abstractions;

namespace D48.KafkaIllegalGeneration;

// When does a commit fail with "Broker: Specified group generation id is not valid", and was the work done twice?
public sealed class GenerationTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{
    static string Id(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    // C1 and C2 own one partition each and have both handled their one message. C2 has committed; C1's handler is not finished.
    // C2 gets busy and does not poll. C3 joins. C1 polls, so it gives up its partition and joins again, and then waits for C2.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task G1_commit_while_the_rebalance_waits_for_another_consumer(bool commitInRevokedHandler)
    {
        var name = commitInRevokedHandler ? "G1 control, commit in the revoked handler" : "G1 commit during the rebalance";
        var topic = await kafka.TopicAsync(partitions: 2, messagesPerPartition: 1);
        var group = Id("g");
        using var c1 = new Member("c1", kafka, topic, group);
        using var c2 = new Member("c2", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Owned.Count == 1 && c2.Owned.Count == 1 && c1.Handled.Any(h => h.TopicPartition == c1.Owned[0]) && c2.Handled.Any(h => h.TopicPartition == c2.Owned[0]), "one partition and message each");
        var message = c1.Handled.Last(h => h.TopicPartition == c1.Owned[0]);
        // c1 may have started alone and read both partitions, so count from here.
        int Runs() => c1.Times(message) + c2.Times(message);
        var runsBefore = Runs();
        c2.Commit(c2.Handled.Last(h => h.TopicPartition == c2.Owned[0]));
        c2.Busy = true;
        await Task.Delay(300);

        Exception? inHandler = null;
        if (commitInRevokedHandler) c1.OnRevoked = c => { c1.OnRevoked = null; inHandler = Record.Exception(() => c1.Commit(message)); };
        var revokes = c1.Revokes;
        using var c3 = new Member("c3", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Revokes > revokes, "c1 to give up its partition");
        await Task.Delay(1500);   // c1's JoinGroup is on its way; c2 still holds up the rebalance
        Assert.Empty(c1.Owned);

        var clock = Stopwatch.StartNew();
        var commit = commitInRevokedHandler ? Task.FromResult(inHandler) : Task.Run(() => (Exception?)Record.Exception(() => c1.Commit(message)));
        await Task.Delay(2000);
        var waiting = !commit.IsCompleted;
        c2.Busy = false;
        var thrown = await commit.WaitAsync(TimeSpan.FromSeconds(90));
        var seconds = clock.Elapsed.TotalSeconds;

        await KafkaFixture.UntilAsync(() => c1.Owned.Count + c2.Owned.Count + c3.Owned.Count == 2, "the new balance");
        await Task.Delay(4000);   // time to read what was not committed
        var again = Runs() + c3.Times(message) - runsBefore;
        var saved = kafka.Saved(group, message.TopicPartition);
        if (thrown is not null) output.WriteLine($"TEXT {name}: {thrown.GetType().FullName}: {thrown.Message}");
        output.WriteLine($"RESULT {name}: {(thrown as KafkaException)?.Error.Code.ToString() ?? thrown?.GetType().Name ?? "no exception"}, fatal={(thrown as KafkaException)?.Error.IsFatal}; " +
                         (commitInRevokedHandler ? "" : $"still waiting after 2 s={waiting}, answered after {seconds:0.0} s; ") + $"saved offset={saved} (message at {message.Offset.Value}); handled again {again} times; other errors=[{string.Join("; ", c1.Errors)}]");

        if (commitInRevokedHandler)
        {
            Assert.Null(thrown);
            Assert.Equal(1, saved);
            Assert.Equal(0, again);
            return;
        }
        var e = Assert.IsAssignableFrom<KafkaException>(thrown);
        Assert.Equal(ErrorCode.IllegalGeneration, e.Error.Code);
        Assert.Equal("Broker: Specified group generation id is not valid", e.Message);
        Assert.True(waiting);
        Assert.Equal(Offset.Unset.Value, saved);
        Assert.Equal(1, again);
    }

    // C1 has read 5 messages of both partitions. C2 joins and takes one partition, handles its 5 messages again and commits them.
    // Only then C1's background handler finishes message 0 of that partition and commits it.
    [Fact]
    public async Task G2_commit_after_the_rebalance_for_a_partition_of_another_consumer()
    {
        var topic = await kafka.TopicAsync(partitions: 2, messagesPerPartition: 5);
        var group = Id("g");
        using var c1 = new Member("c1", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Handled.Count == 10, "c1 to read all");
        using var c2 = new Member("c2", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Owned.Count == 1 && c2.Owned.Count == 1, "one partition each");
        var lost = c2.Owned[0];
        await KafkaFixture.UntilAsync(() => c2.Handled.Count(h => h.TopicPartition == lost) == 5, "c2 to read its 5");
        c2.Commit(new(lost, 4));
        var before = kafka.Saved(group, lost);

        var thrown = Record.Exception(() => c1.Commit(new(lost, 0)));
        var after = kafka.Saved(group, lost);
        c1.Dispose();
        c2.Dispose();
        using var next = new Member("next", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => next.Owned.Count == 2, "the next consumer");
        await Task.Delay(4000);
        var thirdTime = next.Handled.Where(h => h.TopicPartition == lost).Select(h => h.Offset.Value).Order().ToList();
        output.WriteLine($"RESULT G2 commit after the rebalance: {(thrown is null ? "no exception" : thrown.GetType().Name + " " + thrown.Message)}; saved offset {before} -> {after}; message 0 handled by c1 {c1.Times(new(lost, 0))} and c2 {c2.Times(new(lost, 0))} times; " +
                         $"after a restart the next consumer got offsets [{string.Join(",", thirdTime)}] of that partition again");
        Assert.Equal(5, before);
        Assert.Null(thrown);
        Assert.Equal(1, after);
        Assert.Equal([1L, 2, 3, 4], thirdTime);
    }

    // Consume, produce and commit in one Kafka transaction. The metadata is read before a rebalance and used after it.
    [Fact]
    public async Task G3_transaction_with_group_metadata_from_before_the_rebalance()
    {
        var topic = await kafka.TopicAsync(partitions: 1, messagesPerPartition: 1);
        var results = await kafka.TopicAsync(partitions: 1, messagesPerPartition: 0);
        var group = Id("g");
        using var producer = new ProducerBuilder<Null, string>(new ProducerConfig { BootstrapServers = kafka.Bootstrap, TransactionalId = Id("t") }).SetLogHandler((_, _) => { }).Build();
        producer.InitTransactions(TimeSpan.FromSeconds(30));
        var message = new TopicPartitionOffset(topic, 0, 0);
        using var c1 = new Member("c1", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Times(message) == 1, "c1 to read the message");
        var oldMetadata = c1.Consumer.ConsumerGroupMetadata;
        var assigns = c1.Assigns;
        using var c2 = new Member("c2", kafka, topic, group);
        await KafkaFixture.UntilAsync(() => c1.Assigns > assigns && c2.Assigns > 0 && c1.Times(message) + c2.Times(message) == 2, "the rebalance, and the message once more");

        async Task<Exception?> Transaction(IConsumerGroupMetadata metadata)
        {
            producer.BeginTransaction();
            await producer.ProduceAsync(results, new Message<Null, string> { Value = "done" });
            var e = Record.Exception(() => producer.SendOffsetsToTransaction([new TopicPartitionOffset(topic, 0, 1)], metadata, TimeSpan.FromSeconds(30)));
            if (e is null) producer.CommitTransaction(TimeSpan.FromSeconds(30)); else producer.AbortTransaction(TimeSpan.FromSeconds(30));
            return e;
        }

        var thrown = await Transaction(oldMetadata);
        var visibleAfterAbort = Visible(results);
        var savedAfterAbort = kafka.Saved(group, message.TopicPartition);
        var control = await Transaction((c1.Owned.Count == 1 ? c1 : c2).Consumer.ConsumerGroupMetadata);
        var (visible, saved) = (Visible(results), kafka.Saved(group, message.TopicPartition));
        output.WriteLine($"TEXT G3: {thrown?.GetType().FullName}: {thrown?.Message}");
        output.WriteLine($"RESULT G3 old metadata: {(thrown as KafkaException)?.Error.Code.ToString() ?? "no KafkaException"}; after the abort visible={visibleAfterAbort}, saved offset={savedAfterAbort}; message handled {c1.Times(message) + c2.Times(message)} times");
        output.WriteLine($"RESULT G3 control, metadata from after the rebalance: {control?.Message ?? "no exception"}; visible={visible}, saved offset={saved}");
        Assert.Equal(ErrorCode.IllegalGeneration, Assert.IsAssignableFrom<KafkaException>(thrown).Error.Code);
        Assert.Contains("Specified group generation id is not valid", thrown!.Message);
        Assert.Equal((0, Offset.Unset.Value), (visibleAfterAbort, savedAfterAbort));
        Assert.Null(control);
        Assert.Equal((1, 1L), (visible, saved));
        Assert.Equal(2, c1.Times(message) + c2.Times(message));
    }

    int Visible(string topic)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
        { BootstrapServers = kafka.Bootstrap, GroupId = Id("read"), IsolationLevel = IsolationLevel.ReadCommitted, EnablePartitionEof = true }).Build();
        c.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        for (var n = 0; ;)
        {
            var r = c.Consume(TimeSpan.FromSeconds(20)) ?? throw new TimeoutException("no end of partition");
            if (r.IsPartitionEOF) return n;
            n++;
        }
    }
}
