// One consumer instance in its own process. Every line it prints starts with the time in UTC ticks.
// args: <bootstrap> <topic> <group> <default|cooperative> <handler ms> [rev] [commit] [log]
// rev = a revoked handler that only prints a line. commit = Commit() just before Close(). log = an empty log handler. slow = the revoked handler takes 300 ms, like one that saves work.
using System.Diagnostics;
using System.Runtime.InteropServices;
using Confluent.Kafka;

var flags = args[5..];
var ms = int.Parse(args[4]);
void Out(string s) { lock (Console.Out) { Console.WriteLine($"{DateTime.UtcNow.Ticks} {s}"); Console.Out.Flush(); } }

var config = new ConsumerConfig { BootstrapServers = args[0], GroupId = args[2], AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoOffsetStore = false };
if (args[3] == "cooperative") config.PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky;   // otherwise the client's default: range,roundrobin

var builder = new ConsumerBuilder<string, string>(config);
if (flags.Contains("log")) builder.SetLogHandler((_, _) => { });
if (flags.Contains("rev")) builder.SetPartitionsRevokedHandler((_, p) => { Out($"# revoked [{string.Join(",", p.Select(x => x.Partition.Value))}]"); if (flags.Contains("slow")) Thread.Sleep(300); });

using var stop = new CancellationTokenSource();
var ct = stop.Token;
using var term = PosixSignalRegistration.Create(PosixSignal.SIGTERM, s => { s.Cancel = true; stop.Cancel(); });
using var consumer = builder.Build();
consumer.Subscribe(args[1]);
Out("# started");
try
{
    while (!ct.IsCancellationRequested)
    {
        var r = consumer.Consume(ct);
        if (ms > 0) await Task.Delay(ms);   // the handler does not look at the token
        consumer.StoreOffset(r);
        Out($"{r.Partition.Value} {r.Offset.Value}");
    }
}
catch (OperationCanceledException) { }
Out("# loop ended");
if (flags.Contains("commit"))
    try { Out($"# Commit() saved {string.Join(" ", consumer.Commit().Select(o => $"{o.Partition.Value}:{o.Offset.Value}"))}"); }
    catch (KafkaException e) { Out($"# Commit() failed: {e.Error.Code}"); }
var sw = Stopwatch.StartNew();
Out("# Close is called");
consumer.Close();
Out($"# closed in {sw.Elapsed.TotalSeconds:0.00} s");
