using System.Collections.Concurrent; using MassTransit; using MassTransit.Logging; using Microsoft.Extensions.Logging; using RabbitMQ.Client; using Xunit; using Xunit.Abstractions;
namespace Lab;
public record Slow(string Id); public record Healthy(int N); public record Own(int N);
public class Bus(ITestOutputHelper o)
{
    sealed class Fac(Log l) : ILoggerFactory, ILogger
    {
        public void AddProvider(ILoggerProvider p) { } public ILogger CreateLogger(string c) => this; public void Dispose() { }
        public IDisposable? BeginScope<T>(T s) where T : notnull => null; public bool IsEnabled(LogLevel x) => true;
        public void Log<T>(LogLevel x, EventId e, T s, Exception? ex, Func<T, Exception?, string> f)
        { var m = f(s, ex); if (x >= LogLevel.Warning || m.Contains("Shutdown") || m.Contains("Cancel") || m.Contains("Consumer Ok") || m.Contains("Connect")) l.L($"MT {x}: {m} {ex?.GetType().Name} {ex?.Message}".Replace("\n", " ")); }
    }

    // mode: ignore-150 (150 s, ignores the token), ignore-hang (never ends), token (never ends, honours context.CancellationToken), fast (control)
    // prefetch 0 = leave the MassTransit default; -1 = default prefetch with ConcurrentMessageLimit = 1
    [Theory]
    [InlineData("4.1.8", "ignore-150", 0)] [InlineData("4.1.8", "ignore-hang", 0)] [InlineData("4.1.8", "token", 0)] [InlineData("4.1.8", "fast", 0)]
    [InlineData("4.4.2", "ignore-150", 0)] [InlineData("4.4.2", "ignore-hang", 0)] [InlineData("4.4.2", "token", 0)] [InlineData("4.4.2", "fast", 0)]
    [InlineData("4.4.2", "ignore-150", 1)] [InlineData("4.4.2", "token", 1)] [InlineData("4.4.2", "token", -1)] [InlineData("4.1.8", "token", 1)]
    public async Task Timeout(string version, string mode, int prefetch)
    {
        await using var b = await Broker.Start(version); var log = new Log(o); LogContext.ConfigureCurrentLogContext((ILoggerFactory)new Fac(log));
        var slowStarts = new ConcurrentQueue<(double At, bool Redelivered)>(); var ends = new ConcurrentQueue<string>(); var healthy = new ConcurrentQueue<double>(); var own = new ConcurrentQueue<(double At, double Took, string R)>(); double cancelled = -1; var pf = "";
        void Host(IRabbitMqBusFactoryConfigurator c) => c.Host(new Uri($"rabbitmq://{b.Host}:{b.Port}/"), h => { h.Username("lab"); h.Password("lab"); });
        var bus = MassTransit.Bus.Factory.CreateUsingRabbitMq(c =>
        {
            Host(c);
            c.ReceiveEndpoint("slow", e =>
            {
                e.SetQuorumQueue(); e.SetQueueArgument("x-consumer-timeout", 5000); if (prefetch > 0) e.PrefetchCount = prefetch; if (prefetch < 0) e.ConcurrentMessageLimit = 1;
                e.Handler<Slow>(async x =>
                {
                    var red = x.ReceiveContext.Redelivered; slowStarts.Enqueue((log.T, red)); log.L($"SLOW start {x.Message.Id} redelivered={red}");
                    using var reg = x.CancellationToken.Register(() => { if (cancelled < 0) cancelled = log.T; log.L($"token cancelled, {x.Message.Id} redelivered={red}"); });
                    try
                    {
                        if (red || mode == "fast" || x.Message.Id != "s1") await Task.Delay(50);
                        else if (mode == "ignore-150") await Task.Delay(150_000);
                        else await Task.Delay(System.Threading.Timeout.Infinite, mode == "token" ? x.CancellationToken : default);
                        ends.Enqueue(x.Message.Id); log.L($"SLOW end {x.Message.Id} redelivered={red}");
                    }
                    catch (OperationCanceledException) { log.L("SLOW handler cancelled"); throw; }
                });
            });
            c.ReceiveEndpoint("healthy", e => { e.SetQuorumQueue(); e.Handler<Healthy>(x => { healthy.Enqueue(log.T); return Task.CompletedTask; }); });
        });
        var pub = MassTransit.Bus.Factory.CreateUsingRabbitMq(Host);
        await bus.StartAsync(); await pub.StartAsync();
        using var stop = new CancellationTokenSource();
        await using var admin = await b.F().CreateConnectionAsync(); var ac = await admin.CreateChannelAsync();
        var feed = Task.Run(async () => { for (var i = 0; !stop.IsCancellationRequested; i++) { try { await pub.Publish(new Healthy(i), stop.Token); await Task.Delay(1000, stop.Token); } catch (OperationCanceledException) { } } });
        var ownPub = Task.Run(async () => { for (var i = 0; !stop.IsCancellationRequested; i++) { var t = log.T; using var to = new CancellationTokenSource(10_000); var r = "ok"; try { await bus.Publish(new Own(i), to.Token); } catch (Exception e) { r = e.GetType().Name; } own.Enqueue((t, log.T - t, r)); if (r != "ok") log.L($"own publish {r} after {log.T - t:0.0}s"); await Task.Delay(1000); } });
        await Task.Delay(3000); pf = System.Text.RegularExpressions.Regex.Replace((await b.C.ExecAsync(["rabbitmqctl", "-q", "list_consumers", "queue_name", "prefetch_count", "--no-table-headers"])).Stdout.Trim(), @"\s+", " ");
        await Task.Delay(5000); await pub.Publish(new Slow("s1")); var t0 = log.T; log.L("s1 published");
        uint lastC = 99, lastR = 99; double consumer0 = -1, limit = mode == "ignore-hang" ? 420 : mode == "fast" ? 60 : 240; double doneAt = -1; var s2 = false;
        while (log.T - t0 < limit)
        {
            await Task.Delay(500); var q = await ac.QueueDeclarePassiveAsync("slow"); if (q.ConsumerCount != lastC || q.MessageCount != lastR) { log.L($"slow queue: consumers {q.ConsumerCount}, ready {q.MessageCount}"); lastC = q.ConsumerCount; lastR = q.MessageCount; if (lastC == 0 && consumer0 < 0) consumer0 = log.T - t0; }
            if (doneAt < 0 && ends.Contains("s1") && slowStarts.Any(x => x.Redelivered)) doneAt = log.T;
            if (doneAt > 0 && !s2 && log.T - doneAt > 10) { s2 = true; await pub.Publish(new Slow("s2")); log.L("s2 published"); }
            if (s2 && ends.Contains("s2") && log.T - doneAt > 30 && !(mode == "ignore-150" && log.T - t0 < 175)) break;
        }
        var tEnd = log.T; stop.Cancel(); var h = healthy.Order().ToList(); h.Add(tEnd); var gaps = h.Zip(h.Skip(1), (x, y) => (From: x - t0, Len: y - x)).Where(x => x.Len > 2.5).ToList();
        var red1 = slowStarts.Where(x => x.Redelivered).Select(x => (double?)(x.At - t0)).FirstOrDefault(); var errq = "none"; try { await using var ec = await admin.CreateChannelAsync(); errq = (await ec.QueueDeclarePassiveAsync("slow_error")).MessageCount.ToString(); } catch { }
        var os = own.ToList(); var last = await ac.QueueDeclarePassiveAsync("slow");
        log.Res($"Timeout {version} {mode} setting={prefetch} prefetch=[{pf}] consumerGone={consumer0:0.0} tokenCancelled={(cancelled < 0 ? "never" : $"{cancelled - t0:0.0}")} healthyGaps=[{string.Join(" ", gaps.Select(x => $"{x.From:0.0}+{x.Len:0.0}"))}] redeliveredAt={(red1 is { } r1 ? $"{r1:0.0}" : "never")} slowStarts={slowStarts.Count} s2={(s2 ? ends.Contains("s2") ? "handled" : "NOT handled" : "not sent")} ownPublishFailed={os.Count(x => x.R != "ok")}/{os.Count} ownMax={os.Max(x => x.Took):0.0} errorQueue={errq} atEnd=consumers:{last.ConsumerCount},ready:{last.MessageCount} watched={tEnd - t0:0}");
        await Task.WhenAny(Task.WhenAll(Safe(bus), Safe(pub)), Task.Delay(8000));
    }
    static async Task Safe(IBusControl x) { try { using var c = new CancellationTokenSource(5000); await x.StopAsync(c.Token); } catch { } }
}
