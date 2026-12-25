using Confluent.Kafka;
// One message at a time, with rebalance handlers that only write a line.
// Variant name: plain[-sess6][-logh][-revonly][-nolog]. sess6 = session timeout 6 s, logh = an empty log handler, logd = a log handler that writes the debug lines, revonly = only the revoked handler, norev = no rebalance handlers, comh = an offsets-committed handler, coop = CooperativeSticky, commit = Commit() just before Close().
static class Plain
{
    public static async Task Run(string variant, ConsumerConfig config, string topic, Func<ConsumeResult<string, string>, CancellationToken, Task> handle, Action<string> say, CancellationToken ct)
    {
        var m = variant.Split('-'); config.EnableAutoOffsetStore = false; if (m.Contains("sess6")) config.SessionTimeoutMs = 6000; if (m.Contains("coop")) config.PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky;
        var b = new ConsumerBuilder<string, string>(config);
        if (m.Contains("logh")) b.SetLogHandler((_, _) => { });
        if (m.Contains("logd")) { config.Debug = "cgrp,consumer"; b = new ConsumerBuilder<string, string>(config).SetLogHandler((_, l) => Console.Error.WriteLine($"{DateTime.UtcNow:HH:mm:ss.fff} {Environment.ProcessId} {l.Facility} {l.Message}")); }
        if (m.Contains("comh")) b.SetOffsetsCommittedHandler((_, _) => { });
        if (!m.Contains("norev")) b.SetPartitionsRevokedHandler((_, p) => say($"# revoked {p.Count}"));
        if (!m.Contains("norev") && !m.Contains("revonly")) b.SetPartitionsAssignedHandler((_, p) => say($"# assigned {p.Count}")).SetPartitionsLostHandler((_, p) => say($"# lost {p.Count}"));
        using var consumer = b.Build(); consumer.Subscribe(topic);
        try { while (!ct.IsCancellationRequested) { var r = consumer.Consume(ct); await handle(r, ct); consumer.StoreOffset(r); } } catch (OperationCanceledException) { }
        if (m.Contains("commit")) try { consumer.Commit(); say("# committed"); } catch (KafkaException e) { say($"# commit failed: {e.Error.Code}"); }
        say("# Close is called"); consumer.Close();
    }
}
