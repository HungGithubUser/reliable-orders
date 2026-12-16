using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// What consumers see of Kafka transactions, on a real broker: aborted messages with read_committed (librdkafka's default)
/// and read_uncommitted, and what an open transaction that is never finished does to every consumer of its partition.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class KafkaTransactionTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task Aborted_messages_are_hidden_from_read_committed_but_not_from_read_uncommitted()
    {
        var topic = await CreateTopicAsync();
        using (var tx = TransactionalProducer(60000))
        {
            tx.InitTransactions(TimeSpan.FromSeconds(30));
            tx.BeginTransaction();
            for (var i = 1; i <= 5; i++) tx.Produce(topic, new Message<string, string> { Key = "k", Value = $"aborted-{i}" });
            tx.Flush(TimeSpan.FromSeconds(30));   // make sure the 5 are written to the broker before the abort
            tx.AbortTransaction(TimeSpan.FromSeconds(30));

            tx.BeginTransaction();
            for (var i = 1; i <= 3; i++) tx.Produce(topic, new Message<string, string> { Key = "k", Value = $"committed-{i}" });
            tx.CommitTransaction(TimeSpan.FromSeconds(30));
        }

        var committed = ReadAll(topic, IsolationLevel.ReadCommitted, TimeSpan.FromSeconds(8));
        var uncommitted = ReadAll(topic, IsolationLevel.ReadUncommitted, TimeSpan.FromSeconds(8));

        output.WriteLine($"read_committed: {string.Join(",", committed.Select(m => m.Value))}");
        output.WriteLine($"read_uncommitted: {string.Join(",", uncommitted.Select(m => m.Value))}");
        Assert.Equal(["committed-1", "committed-2", "committed-3"], committed.Select(m => m.Value));
        Assert.Equal(8, uncommitted.Count);   // the aborted ones too: a read_uncommitted consumer acts on rolled-back events
    }

    [Fact]
    public async Task An_unfinished_transaction_holds_back_every_message_after_it_for_read_committed_consumers()
    {
        const int transactionTimeoutMs = 10000;
        var topic = await CreateTopicAsync();
        var clock = Stopwatch.StartNew();
        var log = new ConcurrentQueue<string>();
        void Log(string line) => log.Enqueue($"{clock.Elapsed.TotalSeconds,5:F1}s {line}");

        // A transactional producer starts a transaction, writes one message and then hangs: no commit, no abort.
        using var hung = TransactionalProducer(transactionTimeoutMs);
        hung.InitTransactions(TimeSpan.FromSeconds(30));
        hung.BeginTransaction();
        await hung.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = "in-open-transaction" });
        Log("transactional producer wrote 1 message and hangs");

        // An ordinary, non-transactional producer writes to the same partition afterwards.
        using (var plain = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build())
            for (var i = 1; i <= 5; i++)
                await plain.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = $"plain-{i}" });
        Log("plain producer wrote 5 messages");

        var seen = new ConcurrentDictionary<string, ConcurrentQueue<(string Value, double At)>>();
        using var stop = new CancellationTokenSource();
        Task Reader(IsolationLevel level) => Task.Run(() =>
        {
            var name = level == IsolationLevel.ReadCommitted ? "read_committed" : "read_uncommitted";
            var got = seen.GetOrAdd(name, _ => new());
            using var c = Consumer(level);
            c.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
            while (!stop.IsCancellationRequested)
            {
                var r = c.Consume(TimeSpan.FromMilliseconds(100));
                if (r is null || r.IsPartitionEOF) continue;
                got.Enqueue((r.Message.Value, clock.Elapsed.TotalSeconds));
                Log($"{name} got {r.Message.Value}");
            }
        });
        var readers = new[] { Reader(IsolationLevel.ReadCommitted), Reader(IsolationLevel.ReadUncommitted) };

        var deadline = clock.Elapsed.TotalSeconds + 60;
        while (clock.Elapsed.TotalSeconds < deadline && seen.GetValueOrDefault("read_committed")?.Count(m => m.Value.StartsWith("plain")) != 5)
            await Task.Delay(100);
        await Task.Delay(1000);
        stop.Cancel();
        await Task.WhenAll(readers);

        foreach (var line in log) output.WriteLine(line);
        var rc = seen["read_committed"].ToList();
        var ru = seen["read_uncommitted"].ToList();
        var firstPlainAt = rc.First(m => m.Value == "plain-1").At;
        output.WriteLine($"transaction.timeout.ms {transactionTimeoutMs}: read_committed got plain-1 at {firstPlainAt:F1} s; read_uncommitted at {ru.First(m => m.Value == "plain-1").At:F1} s");
        Assert.Equal(6, ru.Count);                                        // read_uncommitted: everything, at once
        Assert.DoesNotContain(rc, m => m.Value == "in-open-transaction"); // the broker aborted the hung transaction
        Assert.Equal(5, rc.Count(m => m.Value.StartsWith("plain")));
        Assert.True(firstPlainAt > transactionTimeoutMs / 1000.0, "plain messages were held back until the transaction timed out");
    }

    IProducer<string, string> TransactionalProducer(int transactionTimeoutMs) => new ProducerBuilder<string, string>(new ProducerConfig
    {
        BootstrapServers = infra.KafkaBootstrapServers,
        TransactionalId = $"tx-{Guid.NewGuid():N}",
        TransactionTimeoutMs = transactionTimeoutMs,
    }).Build();

    IConsumer<string, string> Consumer(IsolationLevel level) => new ConsumerBuilder<string, string>(new ConsumerConfig
    {
        BootstrapServers = infra.KafkaBootstrapServers,
        GroupId = $"g-{Guid.NewGuid():N}",
        IsolationLevel = level,
        EnablePartitionEof = true,
        EnableAutoCommit = false,
    }).Build();

    List<Message<string, string>> ReadAll(string topic, IsolationLevel level, TimeSpan idle)
    {
        using var c = Consumer(level);
        c.Assign(new TopicPartitionOffset(topic, 0, Offset.Beginning));
        var messages = new List<Message<string, string>>();
        var until = DateTime.UtcNow + idle;
        while (DateTime.UtcNow < until)
        {
            var r = c.Consume(TimeSpan.FromMilliseconds(200));
            if (r is null || r.IsPartitionEOF) continue;
            messages.Add(r.Message);
        }
        return messages;
    }

    async Task<string> CreateTopicAsync()
    {
        var topic = $"tx-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        return topic;
    }
}
