using System.Collections.Concurrent; using System.Text; using RabbitMQ.Client; using RabbitMQ.Client.Events; using Xunit; using Xunit.Abstractions;
public class Cuts(ITestOutputHelper o)
{
    const string Q = "orders", D = "orders.dlq";
    static int Count(IReadOnlyBasicProperties p) => p.Headers != null && p.Headers.TryGetValue("x-delivery-count", out var v) ? Convert.ToInt32(v) : -1;
    sealed record Got(string Id, double At, int Count, bool Redelivered, bool Stale);

    static async Task Declare(IChannel c, bool dlx, int messages)
    {
        var a = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
        await c.QueueDeclareAsync(D, true, false, false, new Dictionary<string, object?>(a));
        if (dlx) { a["x-dead-letter-exchange"] = ""; a["x-dead-letter-routing-key"] = D; }
        await c.QueueDeclareAsync(Q, true, false, false, a);
        for (var i = 1; i <= messages; i++) await c.BasicPublishAsync("", Q, true, new BasicProperties { Persistent = true, MessageId = "m" + i }, Encoding.UTF8.GetBytes("x"));
    }

    // A: one cut. mode: token-hang, ignore-hang, ignore-5s
    [Theory]
    [InlineData("4.1.8", "token-hang")] [InlineData("4.1.8", "ignore-hang")] [InlineData("4.1.8", "ignore-5s")]
    [InlineData("4.4.2", "token-hang")] [InlineData("4.4.2", "ignore-hang")] [InlineData("4.4.2", "ignore-5s")]
    public async Task OneCut(string version, string mode)
    {
        await using var b = await Broker.Start(version); var log = new Log(o);
        await using var admin = await b.F().CreateConnectionAsync(); var ac = await admin.CreateChannelAsync(new CreateChannelOptions(true, true));
        await Declare(ac, true, 5);
        var conn = await b.F(true).CreateConnectionAsync(); double cut = 0, back = -1, firstNew = -1; var acked = new ConcurrentQueue<string>(); var got = new ConcurrentQueue<Got>(); var ackErr = 0; var started = new TaskCompletionSource();
        conn.RecoverySucceededAsync += (_, _) => { back = log.T - cut; log.L("recovered"); return Task.CompletedTask; };
        var ch = await conn.CreateChannelAsync(); await ch.BasicQosAsync(0, 5, false); var k = new AsyncEventingBasicConsumer(ch);
        k.ReceivedAsync += async (_, ea) =>
        {
            var g = new Got(ea.BasicProperties.MessageId!, log.T, Count(ea.BasicProperties), ea.Redelivered, ea.CancellationToken.IsCancellationRequested); got.Enqueue(g); log.L($"start {g}");
            if (g.Redelivered && firstNew < 0) firstNew = log.T - cut;
            started.TrySetResult();
            try
            {
                if (mode == "ignore-5s") await Task.Delay(5000);
                else if (g.Id == "m1" && !g.Redelivered) await Task.Delay(Timeout.Infinite, mode == "token-hang" ? ea.CancellationToken : default);
                else await Task.Delay(100, mode == "token-hang" ? ea.CancellationToken : default);
                await ch.BasicAckAsync(ea.DeliveryTag, false); acked.Enqueue(g.Id); log.L($"acked {g.Id}");
            }
            catch (OperationCanceledException) when (ea.CancellationToken.IsCancellationRequested) { log.L($"cancelled {g.Id}"); }
            catch (Exception e) { ackErr++; log.L($"{g.Id} {e.GetType().Name}"); }
        };
        await ch.BasicConsumeAsync(Q, false, k); await started.Task; await Task.Delay(1000);
        cut = log.T; b.P.Cut(); log.L("CUT"); await Task.Delay(1000); b.P.Open();
        var end = log.T + (mode == "ignore-hang" ? 60 : 75); while (log.T < end && acked.Count < 5) await Task.Delay(200);
        await Task.Delay(1500);
        var q = await ac.QueueDeclarePassiveAsync(Q); var d = await ac.QueueDeclarePassiveAsync(D);
        log.Res($"OneCut {version} {mode} back={back:0.0} firstRedelivery={firstNew:0.0} acked={acked.Count}/{acked.Distinct().Count()} runsPerMessage={string.Join(",", got.Where(x => !x.Stale || mode != "token-hang").GroupBy(x => x.Id).Select(x => x.Count()))} countsOnRedelivery={string.Join(",", got.Where(x => x.Redelivered).Select(x => x.Count))} ackErrors={ackErr} ready={q.MessageCount} consumers={q.ConsumerCount} dlq={d.MessageCount}");
        _ = conn.AbortAsync(); 
    }

    // B: a cut every time a handler has just started. Every message needs 2 s and is good.
    // C ("queue-behind"): 30 messages, prefetch 30, 1 s each; the cut comes when one message has been finished on this connection.
    [Theory]
    [InlineData("4.1.8", "token", true)] [InlineData("4.1.8", "token", false)] [InlineData("4.1.8", "ignore", true)] [InlineData("4.1.8", "ignore", false)] [InlineData("4.1.8", "behind", true)]
    [InlineData("4.4.2", "token", true)] [InlineData("4.4.2", "token", false)] [InlineData("4.4.2", "ignore", true)] [InlineData("4.4.2", "ignore", false)] [InlineData("4.4.2", "behind", true)]
    public async Task ManyCuts(string version, string mode, bool dlx)
    {
        await using var b = await Broker.Start(version); var log = new Log(o); var n = mode == "behind" ? 30 : 5; var work = mode == "behind" ? 1000 : 2000; var useToken = mode != "ignore";
        await using var admin = await b.F().CreateConnectionAsync(); var ac = await admin.CreateChannelAsync(new CreateChannelOptions(true, true));
        await Declare(ac, dlx, n);
        var conn = await b.F(true).CreateConnectionAsync(); var acked = new ConcurrentQueue<string>(); var got = new ConcurrentQueue<Got>(); var workDone = new ConcurrentQueue<string>();
        var signal = new SemaphoreSlim(0); var epoch = 0; var signalled = -1; var g0 = new object(); var backs = new List<double>(); double cut = 0;
        void Signal(int e) { lock (g0) { if (signalled == e || e != epoch) return; signalled = e; } signal.Release(); }
        conn.RecoverySucceededAsync += (_, _) => { backs.Add(log.T - cut); return Task.CompletedTask; };
        var ch = await conn.CreateChannelAsync(); await ch.BasicQosAsync(0, (ushort)n, false); var k = new AsyncEventingBasicConsumer(ch); 
        k.ReceivedAsync += async (_, ea) =>
        {
            var g = new Got(ea.BasicProperties.MessageId!, log.T, Count(ea.BasicProperties), ea.Redelivered, ea.CancellationToken.IsCancellationRequested); got.Enqueue(g);
            var me = epoch; if (!g.Stale) log.L($"cut {me}: start {g.Id} count {g.Count}");
            try
            {
                if (mode != "behind" && !g.Stale) Signal(me);
                await Task.Delay(work, useToken ? ea.CancellationToken : default); workDone.Enqueue(g.Id);
                await ch.BasicAckAsync(ea.DeliveryTag, false); acked.Enqueue(g.Id); log.L($"acked {g.Id}");
                if (mode == "behind") Signal(me);
            }
            catch (Exception) { }
        };
        await ch.BasicConsumeAsync(Q, false, k); var cuts = 0;
        while (cuts < 40)
        {
            if (!await signal.WaitAsync(45000)) break;
            await Task.Delay(300); cut = log.T; b.P.Cut(); cuts++; await Task.Delay(1000); lock (g0) epoch++; b.P.Open();
            var w = log.T + 1.5; while (log.T < w) await Task.Delay(100);
            var s = await ac.QueueDeclarePassiveAsync(Q); if (s.MessageCount == 0 && s.ConsumerCount == 0) { log.L($"queue empty after cut {cuts}"); break; }
        }
        await Task.Delay(3000);
        var q = await ac.QueueDeclarePassiveAsync(Q); var d = await ac.QueueDeclarePassiveAsync(D); var dead = new List<string>();
        while (await ac.BasicGetAsync(D, true) is { } r) dead.Add(r.BasicProperties.MessageId + ":" + (r.BasicProperties.Headers!.TryGetValue("x-first-death-reason", out var v) ? Encoding.UTF8.GetString((byte[])v!) : "?"));
        var realStart = got.Where(x => !x.Stale || mode == "ignore").Select(x => x.Id).ToHashSet(); var neverStarted = dead.Select(x => x.Split(':')[0]).Where(x => !realStart.Contains(x)).ToList();
        var ids = Enumerable.Range(1, n).Select(i => "m" + i); var lost = ids.Where(i => !acked.Contains(i) && !dead.Any(x => x.StartsWith(i + ":"))).ToList();
        log.Res($"ManyCuts {version} {mode} dlx={dlx} cuts={cuts} maxCount={got.Max(x => x.Count)} acked={acked.Distinct().Count()} workDone={workDone.Count} dlq={dead.Count} neverStarted={neverStarted.Count} gone={(q.MessageCount == 0 ? lost.Count : 0)} ready={q.MessageCount} back={(backs.Count > 0 ? $"{backs.Min():0.0}-{backs.Max():0.0}" : "none")} dead=[{string.Join(" ", dead)}]");
        _ = conn.AbortAsync();
    }
}
