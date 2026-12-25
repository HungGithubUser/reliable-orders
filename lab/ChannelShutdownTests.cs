using System.Collections.Concurrent;
using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;

namespace SourceClaims;

// The broker ends a consumer whose message is not acked in time. Where does the application open the new channel?
// Inside ChannelShutdownAsync, inside UnregisteredAsync, or in a background task that one of them signals (control).
// A second consumer on another channel of the same connection gets a message every 0.2 s, from a publisher on its own connection.
public sealed class ChannelShutdownTests(ITestOutputHelper output)
{
    enum Where { InChannelShutdown, InUnregistered, InBackground }
    record Result(string Name, bool Opened, double OpenSeconds, string Error, double MaxGap, double GapStart, bool Resubscribed, bool OldChannelOpen);

    [Fact]
    public async Task Open_a_channel_when_the_broker_closes_one()       // RabbitMQ 4.1: the channel is closed with 406
    {
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.1.8-alpine").Build();
        await rabbit.StartAsync();
        var uri = new Uri(rabbit.GetConnectionString());
        var all = await Task.WhenAll(Enumerable.Range(1, 3).SelectMany(run => new[]
        {
            Case(uri, run, Where.InChannelShutdown, 20), Case(uri, run, Where.InChannelShutdown, 8),
            Case(uri, run, Where.InUnregistered, 20), Case(uri, run, Where.InUnregistered, 8), Case(uri, run, Where.InBackground, 20),
        }));
        Print("4.1.8", all);
        foreach (var r in all)
        {
            Assert.False(r.OldChannelOpen);
            if (r.Name.StartsWith("InBackground")) { Assert.True(r.Opened); Assert.True(r.Resubscribed); Assert.InRange(r.OpenSeconds, 0, 2); Assert.InRange(r.MaxGap, 0, 2); }
            else { var limit = r.Name.EndsWith(" 20") ? 20 : 8; Assert.False(r.Opened); Assert.InRange(r.OpenSeconds, limit - 0.5, limit + 2); Assert.InRange(r.MaxGap, limit - 1, limit + 3); }
        }
    }

    [Fact]
    public async Task Open_a_channel_when_the_broker_only_cancels_the_consumer()   // RabbitMQ 4.4, prefetch 1: observation only
    {
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.4.2-alpine").Build();
        await rabbit.StartAsync();
        var uri = new Uri(rabbit.GetConnectionString());
        Print("4.4.2", await Task.WhenAll(Enumerable.Range(1, 3).SelectMany(run => new[] { Case(uri, run, Where.InUnregistered, 20), Case(uri, run, Where.InBackground, 20) })));
    }

    void Print(string broker, Result[] all)
    {
        output.WriteLine($"RabbitMQ {broker}, client {System.Diagnostics.FileVersionInfo.GetVersionInfo(typeof(IConnection).Assembly.Location).ProductVersion}");
        foreach (var r in all.OrderBy(r => r.Name)) output.WriteLine($"RESULT {r.Name}: opened={r.Opened} after {r.OpenSeconds:F2}s {r.Error}; longest gap on the healthy channel {r.MaxGap:F2}s, from {r.GapStart:F2}s after the event; new consumer got a message={r.Resubscribed}; old channel open={r.OldChannelOpen}");
    }

    static async Task<Result> Case(Uri uri, int run, Where where, int continuation)
    {
        var clock = Stopwatch.StartNew();
        double Now() => clock.Elapsed.TotalSeconds;
        var factory = new ConnectionFactory { Uri = uri, ContinuationTimeout = TimeSpan.FromSeconds(continuation) };
        await using var pubConn = await new ConnectionFactory { Uri = uri }.CreateConnectionAsync();
        var conn = await factory.CreateConnectionAsync();
        var id = Guid.NewGuid().ToString("N"); string slowQ = "slow-" + id, okQ = "ok-" + id;
        await using var pub = await pubConn.CreateChannelAsync();
        await pub.QueueDeclareAsync(slowQ, true, false, false, new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-consumer-timeout"] = 5000 });
        await pub.QueueDeclareAsync(okQ, true, false, false);
        await pub.BasicPublishAsync("", slowQ, new byte[] { 1 });

        var got = new ConcurrentQueue<double>();
        var okCh = await conn.CreateChannelAsync();
        var ok = new AsyncEventingBasicConsumer(okCh);
        ok.ReceivedAsync += (_, _) => { got.Enqueue(Now()); return Task.CompletedTask; };
        await okCh.BasicConsumeAsync(okQ, true, ok);
        using var stop = new CancellationTokenSource();
        var publishing = Task.Run(async () => { while (!stop.IsCancellationRequested) { await pub.BasicPublishAsync("", okQ, new byte[] { 1 }); await Task.Delay(200); } });

        double eventAt = double.NaN, openTook = double.NaN; var opened = false; var error = ""; var finished = false; var resubscribed = false; var once = 0;
        async Task Open()
        {
            if (Interlocked.Exchange(ref once, 1) == 1) return;
            var t = Now();
            try
            {
                var ch = await conn.CreateChannelAsync(); opened = true; openTook = Now() - t;
                var c = new AsyncEventingBasicConsumer(ch);
                c.ReceivedAsync += async (_, ea) => { resubscribed = true; await ch.BasicAckAsync(ea.DeliveryTag, false); };
                await ch.BasicConsumeAsync(slowQ, false, c);
            }
            catch (Exception ex) { if (!opened) openTook = Now() - t; error = $"{ex.GetType().Name}: {ex.Message.Split('\n')[0]}"; }
            finished = true;
        }
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var background = Task.Run(async () => { await signal.Task; await Open(); });

        var slowCh = await conn.CreateChannelAsync();
        await slowCh.BasicQosAsync(0, 1, false);
        var slow = new AsyncEventingBasicConsumer(slowCh);                          // gets the message and never acks it
        slow.ReceivedAsync += (_, _) => Task.CompletedTask;
        async Task On(Where me)
        {
            if (double.IsNaN(eventAt)) eventAt = Now();
            if (where == Where.InBackground) signal.TrySetResult(); else if (where == me) await Open();
        }
        slowCh.ChannelShutdownAsync += (_, _) => stop.IsCancellationRequested ? Task.CompletedTask : On(Where.InChannelShutdown);
        slow.UnregisteredAsync += (_, _) => stop.IsCancellationRequested ? Task.CompletedTask : On(Where.InUnregistered);
        await slowCh.BasicConsumeAsync(slowQ, false, slow);

        await Sh.Until(() => finished, 170);
        await Task.Delay(4000);
        var oldOpen = slowCh.IsOpen;
        stop.Cancel(); signal.TrySetResult(); await publishing;
        var times = got.Where(t => t > eventAt - 1).ToArray();
        double gap = 0, gapStart = 0;
        for (var i = 1; i < times.Length; i++) if (times[i] - times[i - 1] > gap) { gap = times[i] - times[i - 1]; gapStart = times[i - 1] - eventAt; }
        if (times.Length == 0 || Now() - times[^1] > gap) { gap = Now() - (times.Length == 0 ? eventAt : times[^1]); gapStart = 0; }
        try { await conn.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30)); } catch { }
        return new($"{where} run {run}, ContinuationTimeout {continuation}", opened, openTook, error, gap, gapStart, resubscribed, oldOpen);
    }
}
