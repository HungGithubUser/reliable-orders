using Xunit.Abstractions;

namespace D11.KafkaFlowTests;

// Question 3. 20 messages, 1 partition; the handler throws on message 5, every time.
public sealed class ThrowTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{
    [Fact]
    public Task Handler_throws() => Task.WhenAll(
        RunAsync("throw kafkaflow default-log", "kafkaflow", 5, logHandler: false),
        RunAsync("throw kafkaflow with-log-handler", "kafkaflow", 5, logHandler: true),
        RunAsync("throw control-no-throw", "kafkaflow", -1, logHandler: false),
        RunAsync("throw control-plain-loop", "plain", 5, logHandler: false));

    async Task RunAsync(string name, string engine, int throwOn, bool logHandler)
    {
        await using var c = new Case(kafka, output, name, partitions: 1);
        await c.CreateAsync(20);
        var s = c.Settings with { Engine = engine, ThrowOnSeq = throwOn, LogHandler = logHandler };
        var a = c.Start(s);
        var plain = engine == "plain";
        if (plain) Assert.NotNull(await a.WaitForExitAsync(90));       // the exception stops the host
        else
        {
            await c.WaitAllCommittedAsync(90);
            a.Signal("TERM");
            Assert.NotNull(await a.WaitForExitAsync(60));
        }
        var committed = (await c.CommittedAsync())[0];
        var aLog = a.Log.ToArray();
        c.Produce(1);                                                  // message 20 proves that the restarted consumer reads
        var b = c.Start(s with { ThrowOnSeq = -1 });
        await b.WaitForAsync(e => e.Kind == "done" && e.Seq == 20, 90);
        var restarted = b.Events.Where(e => e.Kind == "start").Select(e => e.Seq).Order().ToArray();
        var mentions = aLog.Count(l => l.Contains("handler failed on purpose"));
        c.Result($"throws={a.Events.Count(e => e.Kind == "throw")}, starts of message 5 before the restart={a.Events.Count(e => e.Kind == "start" && e.Seq == 5)}, committed={committed}, " +
                 $"restarted consumer handled [{string.Join(",", restarted)}], log lines that mention the exception={mentions}, all log lines: {string.Join(" / ", aLog.Take(14))}");
        Assert.Equal(throwOn < 0 ? 0 : 1, a.Events.Count(e => e.Kind == "throw"));
        if (plain)
        {
            Assert.Equal(5, committed);
            Assert.Equal(Enumerable.Range(5, 16), restarted);
            return;
        }
        Assert.Equal(20, committed);
        Assert.Equal([20], restarted);
        Assert.Equal(logHandler ? 1 : 0, mentions);
    }
}

// Question 4. One worker, buffer 100, Generic Host with its default 30 s ShutdownTimeout. SIGTERM 3 s into the handler of message 0.
public sealed class StopTests(KafkaFixture kafka, ITestOutputHelper output) : IClassFixture<KafkaFixture>
{
    [Fact]
    public Task Graceful_stop() => Task.WhenAll(
        RunAsync("stop 1 message, 8 s handler", 1, 8, "TERM", done: 1, exit: (4, 8)),
        RunAsync("stop 50 waiting, 8 s handler", 50, 8, "TERM", done: 4, exit: (29, 33)),
        RunAsync("stop 150 waiting, 8 s handler", 150, 8, "TERM", done: 4, exit: (34, 38)),
        RunAsync("stop 1 message, 45 s handler", 1, 45, "TERM", done: 0, exit: (29, 33)),
        RunAsync("stop control-stop-timeout-10, 50 waiting, 8 s handler", 50, 8, "TERM", done: 1, exit: (9, 13), stopTimeout: 10),   // is it really WorkerStopTimeout?
        RunAsync("stop control-SIGKILL, 8 s handler", 1, 8, "KILL", done: 0, exit: (0, 2)));

    async Task RunAsync(string name, int messages, int handlerSeconds, string signal, int done, (double Min, double Max) exit, int stopTimeout = 0)
    {
        await using var c = new Case(kafka, output, name, partitions: 1);
        await c.CreateAsync(messages);
        var s = c.Settings with { Workers = 1, WorkerStopSeconds = stopTimeout, MinMs = handlerSeconds * 1000, MaxMs = handlerSeconds * 1000 };
        var a = c.Start(s);
        await a.WaitForAsync(e => e.Kind == "start", 90);
        await Task.Delay(3000);
        var at = a.Signal(signal);
        var took = await a.WaitForExitAsync(90, at);
        var committed = (await c.CommittedAsync())[0];
        int started = a.Events.Count(e => e.Kind == "start"), finished = a.Events.Count(e => e.Kind == "done");
        c.Produce(1);
        var b = c.Start(s with { MinMs = 10, MaxMs = 10 });
        var first = await b.WaitForAsync(e => e.Kind == "start", 90);
        await b.WaitForAsync(e => e.Kind == "done" && e.Seq == messages, 90);
        var again = c.Analyse(messages);
        c.Result($"exit {took:F1} s after SIG{signal} with code {(took is null ? "none" : a.ExitCode)}, started={started}, finished={finished}, committed={committed}, " +
                 $"restarted consumer began at message {first.Seq}, handled again={again.Again}, lost={again.Lost}; log: {c.LogLines}; {string.Join(" / ", a.Log.Where(l => l.Contains("xception")).Take(4))}");
        Assert.NotNull(took);
        Assert.InRange(took.Value, exit.Min, exit.Max);
        Assert.Equal(done, finished);
        Assert.Equal(done, committed);
        Assert.Equal(done, first.Seq);
        Assert.Equal(0, again.Lost);
        Assert.Equal(started - done, again.Again);
    }
}
