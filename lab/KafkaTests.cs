using System.Text.RegularExpressions;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using DotNet.Testcontainers.Builders;
using Xunit;
using Xunit.Abstractions;
public class KafkaTests(ITestOutputHelper o) : Base(o), IAsyncLifetime
{
    const string P = "/opt/kafka/bin/";
    const string B = "--bootstrap-server localhost:9092";
    const string G = P + "kafka-consumer-groups.sh " + B;
    public async Task InitializeAsync()
    {
        C = new ContainerBuilder().WithImage("apache/kafka:4.4.0").WithPortBinding(9092, 9092)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Kafka Server started")).Build();
        await C.StartAsync();
    }
    public async Task DisposeAsync() => await C.DisposeAsync();

    static async Task Topic(string t, int parts)
    {
        using var a = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = "localhost:9092" }).Build();
        await a.CreateTopicsAsync([new TopicSpecification { Name = t, NumPartitions = parts, ReplicationFactor = 1 }]);
        await Task.Delay(1000);
    }
    static IProducer<string, string> Prod(string? tx = null)
    {
        var c = new ProducerConfig { BootstrapServers = "localhost:9092" };
        if (tx != null) { c.TransactionalId = tx; c.TransactionTimeoutMs = 600000; }
        return new ProducerBuilder<string, string>(c).Build();
    }
    static async Task Fill(string t, int p, int n, Func<int, Timestamp>? ts = null)
    {
        using var pr = Prod();
        for (var i = 0; i < n; i++)
        {
            var m = new Message<string, string> { Key = "k" + i, Value = $"p{p}-m{i}" };
            if (ts != null) m.Timestamp = ts(i);
            await pr.ProduceAsync(new TopicPartition(t, p), m);
        }
    }
    static void Commit(string g, params (string t, int p, long o)[] x)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = "localhost:9092", GroupId = g, EnableAutoCommit = false }).Build();
        c.Commit(x.Select(y => new TopicPartitionOffset(y.t, y.p, y.o)));
    }
    static string Off(string g, string t, int parts)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = "localhost:9092", GroupId = g }).Build();
        return string.Join(",", c.Committed(Enumerable.Range(0, parts).Select(p => new TopicPartition(t, p)), TimeSpan.FromSeconds(20)).Select(x => x.Offset.Value < 0 ? "-" : x.Offset.Value.ToString()));
    }
    static List<string> Read(string t, int p, long from, int secs = 6)
    {
        using var c = new ConsumerBuilder<Ignore, string>(new ConsumerConfig { BootstrapServers = "localhost:9092", GroupId = "r" + Guid.NewGuid(), IsolationLevel = IsolationLevel.ReadCommitted, EnableAutoCommit = false }).Build();
        c.Assign(new TopicPartitionOffset(t, p, from));
        var l = new List<string>(); var end = DateTime.UtcNow.AddSeconds(secs);
        while (DateTime.UtcNow < end) { var r = c.Consume(500); if (r != null) l.Add($"{r.Offset.Value}:{r.Message.Value}"); }
        return l;
    }

    // ---- step over one message
    [Fact]
    public async Task A_StepOver()
    {
        await Topic("orders", 2); await Fill("orders", 0, 30); await Fill("orders", 1, 5);
        var shift = G + " --group order-service --topic orders:0 --reset-offsets --shift-by 1 --execute";
        var to = G + " --group order-service --topic orders:0 --reset-offsets --to-offset 18 --execute";
        Commit("order-service", ("orders", 0, 17), ("orders", 1, 3));
        await Sh(P + "kafka-console-consumer.sh " + B + " --topic orders --partition 0 --offset 17 --max-messages 1 --property print.key=true --property print.headers=true > /tmp/message-17.txt; cat /tmp/message-17.txt");
        await Sh(shift); Log("RESULT shift once " + Off("order-service", "orders", 2)); Assert.Equal("18,3", Off("order-service", "orders", 2));
        await Sh(shift); Log("RESULT shift twice " + Off("order-service", "orders", 2)); Assert.Equal("19,3", Off("order-service", "orders", 2));
        await Sh(G + " --describe --group order-service");
        await Sh(to); Log("RESULT put back with to-offset 18: " + Off("order-service", "orders", 2)); Assert.Equal("18,3", Off("order-service", "orders", 2));
        Commit("order-service", ("orders", 0, 17), ("orders", 1, 3));
        await Sh(to); Log("RESULT to-offset once " + Off("order-service", "orders", 2));
        await Sh(to); Log("RESULT to-offset twice " + Off("order-service", "orders", 2));
        // no commit on the partition
        Commit("order-service2", ("orders", 1, 3));
        await Sh(shift.Replace("order-service", "order-service2")); Log("RESULT shift, no commit " + Off("order-service2", "orders", 2));
        await Sh(to.Replace("order-service", "order-service2")); Log("RESULT to-offset, no commit " + Off("order-service2", "orders", 2));
        // wrong group name
        await Sh(shift.Replace("order-service", "typo")); Log("RESULT shift, wrong group: right group " + Off("order-service", "orders", 2) + " typo group " + Off("typo", "orders", 2));
        // a running consumer, then a killed one
        Commit("order-service", ("orders", 0, 17), ("orders", 1, 3));
        await Sh("(" + P + "kafka-console-consumer.sh " + B + " --topic orders --group order-service --consumer-property enable.auto.commit=false > /tmp/c.txt 2>&1 &) ; sleep 12; cat /tmp/c.txt | head -3");
        await Sh(shift); Log("RESULT shift while running " + Off("order-service", "orders", 2));
        await Sh("pkill -9 -f 'group order-service' ; sleep 2");
        await Sh(shift); Log("RESULT shift just after kill " + Off("order-service", "orders", 2)); Assert.Equal("17,3", Off("order-service", "orders", 2));
    }

    // ---- the stuck offset is a transaction marker, the message is the one after it
    [Fact]
    public async Task A2_StepOverMarker()
    {
        await Topic("orders", 1);
        using (var p = Prod("tx-a"))
        {
            p.InitTransactions(TimeSpan.FromSeconds(30));
            for (var b = 0; b < 3; b++)
            {
                p.BeginTransaction();
                for (var i = 0; i < 4; i++) p.Produce("orders", new Message<string, string> { Key = "k", Value = $"b{b}-m{i}" });
                p.CommitTransaction();
            }
        }
        // offsets 0-3 data, 4 marker, 5-8 data, 9 marker, 10-13 data. After handling offset 3, a consumer that commits offset+1 has 4
        Commit("order-service", ("orders", 0, 4));
        await Sh(P + "kafka-console-consumer.sh " + B + " --topic orders --partition 0 --offset 4 --max-messages 1 --property print.offset=true");
        await Sh(G + " --group order-service --topic orders:0 --reset-offsets --shift-by 1 --execute");
        var at = long.Parse(Off("order-service", "orders", 1));
        Log($"RESULT marker: shift-by 1 gives {at}, next message is {Read("orders", 0, at)[0]}");
        await Sh(G + " --group order-service --topic orders:0 --reset-offsets --to-offset 6 --execute");
        at = long.Parse(Off("order-service", "orders", 1));
        Log($"RESULT marker: to-offset saved+1 gives {at}, next message is {Read("orders", 0, at)[0]}");
    }

    // ---- copy offsets to a new group
    [Fact]
    public async Task B_Copy()
    {
        await Topic("t1", 3); await Topic("t2", 1);
        for (var p = 0; p < 3; p++) await Fill("t1", p, 10);
        await Fill("t2", 0, 10);
        Commit("old-group", ("t1", 0, 5), ("t1", 1, 10), ("t2", 0, 7));
        var export = G + " --group old-group --reset-offsets --to-current --all-topics --export --dry-run > /tmp/offsets.csv; cat /tmp/offsets.csv";
        var import = G + " --group new-group --reset-offsets --from-file /tmp/offsets.csv --execute";
        string New() => "t1 " + Off("new-group", "t1", 3) + " t2 " + Off("new-group", "t2", 1);
        await Sh(export); await Sh(import); Log("RESULT copy " + New()); Assert.Equal("t1 5,10,- t2 7", New());
        await Sh(import); Log("RESULT copy twice " + New());
        Commit("new-group", ("t1", 0, 9)); await Sh(import); Log("RESULT copy again after the new group moved to 9: " + New());
        // old consumers still running
        await Sh("(" + P + "kafka-console-consumer.sh " + B + " --topic t2 --group old-group --consumer-property enable.auto.commit=false > /tmp/c.txt 2>&1 &) ; sleep 12");
        await Sh(export);
        Commit("new-group", ("t1", 0, 1), ("t2", 0, 1));
        await Sh(import); Log("RESULT export while the old group runs, then import: " + New() + " (new group had t1 1, t2 1)"); Assert.Equal("t1 1,10,- t2 1", New());
        await Sh("pkill -f 'group old-group'; sleep 3");
        // a topic of the old group is gone
        await Sh(P + "kafka-topics.sh " + B + " --delete --topic t2; sleep 3");
        await Sh(export); await Sh(import); Log("RESULT after a topic was deleted: t1 " + Off("new-group", "t1", 3));
        // new group is already running
        await Sh("(" + P + "kafka-console-consumer.sh " + B + " --topic t1 --group new-group --consumer-property enable.auto.commit=false > /tmp/c.txt 2>&1 &) ; sleep 12");
        Commit("x", ("t1", 0, 1));
        await Sh(import); Log("RESULT new group running: t1 " + Off("new-group", "t1", 3));
    }

    // ---- rewind to a time
    [Fact]
    public async Task C_ToDatetime()
    {
        var d = new DateTime(2026, 12, 23, 5, 0, 0, DateTimeKind.Utc);
        // broker accepts old timestamps; retention is raised so nothing is deleted
        await Topic("my-topic", 3);
        await Sh(P + "kafka-configs.sh " + B + " --alter --topic my-topic --add-config retention.ms=-1");
        Timestamp T(int i) => new(d.AddHours(i));
        await Fill("my-topic", 0, 8, T);   // 05:00 to 12:00
        await Fill("my-topic", 1, 8, T);
        await Fill("my-topic", 2, 2, T);   // 05:00 and 06:00 only
        void Set() => Commit("my-group", ("my-topic", 0, 8), ("my-topic", 1, 1), ("my-topic", 2, 1));
        var cmd = G + " --group my-group --topic my-topic --reset-offsets --to-datetime 2026-12-23T08:00:00.000 --execute";
        Set(); Log("RESULT before: " + Off("my-group", "my-topic", 3) + " (partition 1 and 2 lag)");
        await Sh(cmd.Replace("--execute", "--dry-run")); await Sh(G + " --describe --group my-group");
        await Sh(cmd); Log("RESULT to-datetime: " + Off("my-group", "my-topic", 3)); Assert.Equal("3,3,2", Off("my-group", "my-topic", 3));
        Log("RESULT skipped and never handled: " + string.Join(" ", Read("my-topic", 1, 1).Take(2)) + " " + string.Join(" ", Read("my-topic", 2, 1).Take(1)));
        await Sh(cmd); Log("RESULT twice: " + Off("my-group", "my-topic", 3));
        Set(); await Sh("export TZ=Asia/Tokyo; date; " + cmd); Log("RESULT other time zone: " + Off("my-group", "my-topic", 3));
        Set(); await Sh(cmd.Replace("--topic my-topic", "--topic my-topic:0")); Log("RESULT only partition 0: " + Off("my-group", "my-topic", 3)); Assert.Equal("3,1,1", Off("my-group", "my-topic", 3));
        await Sh("(" + P + "kafka-console-consumer.sh " + B + " --topic my-topic --group my-group --consumer-property enable.auto.commit=false > /tmp/c.txt 2>&1 &) ; sleep 12");
        await Sh(cmd + "; echo exit=$?"); Log("RESULT while running: " + Off("my-group", "my-topic", 3));
    }

    // ---- abort a transaction by hand
    [Fact]
    public async Task D_Abort()
    {
        await Topic("my-topic", 1); await Fill("my-topic", 0, 3);
        const string X = P + "kafka-transactions.sh " + B;
        using var p = Prod("tx-live");
        p.InitTransactions(TimeSpan.FromSeconds(30)); p.BeginTransaction();
        for (var i = 0; i < 3; i++) p.Produce("my-topic", new Message<string, string> { Key = "k", Value = "live" + i });
        p.Flush(TimeSpan.FromSeconds(10));
        await Task.Delay(TimeSpan.FromSeconds(130));
        await Sh(X + " find-hanging --topic my-topic");
        await Sh(X + " find-hanging --topic my-topic --max-transaction-timeout 1");
        await Sh(X + " describe-producers --topic my-topic --partition 0");
        Log("RESULT before: " + string.Join(" ", Read("my-topic", 0, 0)));
        await Sh(X + " abort --topic my-topic --partition 0 --start-offset 1"); Log("RESULT wrong start offset: " + string.Join(" ", Read("my-topic", 0, 0)));
        await Sh(X + " abort --topic my-topic --partition 0 --start-offset 3"); Log("RESULT live one aborted: " + string.Join(" ", Read("my-topic", 0, 0)));
        await Sh(X + " abort --topic my-topic --partition 0 --start-offset 3");
        try { p.Produce("my-topic", new Message<string, string> { Key = "k", Value = "live3" }); p.CommitTransaction(TimeSpan.FromSeconds(30)); Log("RESULT the producer's commit succeeded"); }
        catch (Exception e) { Log("RESULT the producer's commit failed: " + e.GetType().Name + " " + e.Message); }
        Log("RESULT after commit: " + string.Join(" ", Read("my-topic", 0, 0)));
    }
}
