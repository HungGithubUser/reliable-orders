using System.Diagnostics;
using System.Text;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace D43a.RabbitAlarmPublish;

// rabbitmq-dotnet-reliability-guide: "a broker with a memory or disk alarm can hold the caller until the alarm ends".
// One tracked publish during a memory alarm (watermark 0), without a token and with one of 10 s. The alarm ends after 180 s.
// The controls run the same steps with watermark 0.6, the default, so no alarm is raised.
public sealed class AlarmPublishTests(ITestOutputHelper output)
{
    static readonly TimeSpan Hold = TimeSpan.FromSeconds(180), PublishTimeout = TimeSpan.FromSeconds(10);

    sealed record Case(string Name, bool Alarm, bool Token, bool CloseDuringAlarm = false);
    sealed record Result(Case Case, string Alarms, double? BlockedEventAt, string Outcome, double EndedAt, double ClearedAt, double ClearReturnedAt,
        uint CountBeforeClear, uint CountAtEnd, string Closed, bool OpenBeforeClear);

    [Fact]
    public async Task One_confirmed_publish_during_a_memory_alarm()
    {
        var results = await Task.WhenAll(new Case[]
        {
            new("B1 alarm, no token", true, false),
            new("B2 alarm, token", true, true),
            new("B3 alarm, token, connection closed", true, true, true),
            new("B4 control, no token", false, false),
            new("B5 control, token", false, true),
        }.Select(RunAsync));

        foreach (var r in results)
            output.WriteLine($"RESULT {r.Case.Name}: alarms={r.Alarms}; ConnectionBlocked event at {(r.BlockedEventAt is { } b ? $"{b:F1}" : "never")}; publish: {r.Outcome} at {r.EndedAt:F2} s; "
                + $"alarm cleared between {r.ClearedAt:F1} and {r.ClearReturnedAt:F1} s; in queue before clear={r.CountBeforeClear}, 30 s after={r.CountAtEnd}; close: {r.Closed}; connection open before clear={r.OpenBeforeClear}");

        foreach (var r in results.Where(r => !r.Case.Alarm))
        {
            Assert.Equal("[]", r.Alarms);
            Assert.Equal("completed", r.Outcome);
            Assert.InRange(r.EndedAt, 0, 2);
            Assert.Equal(1u, r.CountBeforeClear);
            Assert.Equal(1u, r.CountAtEnd);
        }
        foreach (var r in results.Where(r => r.Case.Alarm)) Assert.Contains("memory", r.Alarms);
        Check(results);
    }

    // The claims for the alarm.
    static void Check(Result[] results)
    {
        foreach (var r in results.Where(r => r.Case.Alarm)) { Assert.NotNull(r.BlockedEventAt); Assert.Equal(0u, r.CountBeforeClear); }
        var (noToken, token, closed) = (results[0], results[1], results[2]);
        // No token: waits until the alarm ends, then completes. The connection stays up.
        Assert.Equal("completed", noToken.Outcome);
        Assert.InRange(noToken.EndedAt, noToken.ClearedAt, noToken.ClearReturnedAt + 5);
        Assert.True(noToken.OpenBeforeClear);
        Assert.Equal(1u, noToken.CountAtEnd);
        // Token: ends the wait, not the publish. The message is stored after the alarm.
        Assert.Equal("TaskCanceledException", token.Outcome);
        Assert.InRange(token.EndedAt, 9.5, 13);
        Assert.Equal(1u, token.CountAtEnd);
        // Token, and the connection is closed during the alarm: the message is not stored.
        Assert.Equal("TaskCanceledException", closed.Outcome);
        Assert.Equal(0u, closed.CountAtEnd);
    }

    static async Task<Result> RunAsync(Case c)
    {
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine")
            .WithName($"d43a-rabbit-alarm-publish-{Guid.NewGuid():N}")
            .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 500_000_000)
            .Build();
        await rabbit.StartAsync();
        var factory = new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) };
        await using var watcher = await factory.CreateConnectionAsync();          // never publishes, so it is never blocked
        await using var watch = await watcher.CreateChannelAsync();
        await watch.QueueDeclareAsync("orders", durable: true, exclusive: false, autoDelete: false);

        var connection = await factory.CreateConnectionAsync();
        var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
        await PublishAsync(channel, "warm-up", default);                          // the connection works and has published before
        await watch.QueuePurgeAsync("orders");

        var clock = new Stopwatch();
        double? blockedAt = null;
        connection.ConnectionBlockedAsync += (_, _) => { blockedAt ??= clock.Elapsed.TotalSeconds; return Task.CompletedTask; };

        await CtlAsync(rabbit, "set_vm_memory_high_watermark", c.Alarm ? "0" : "0.6");
        var alarms = "[]";
        for (var i = 0; i < 20; i++)
        {
            alarms = (await CtlAsync(rabbit, "eval", "rabbit_alarm:get_alarms().")).Trim();
            if (!c.Alarm || alarms != "[]") break;
            await Task.Delay(500);
        }

        clock.Start();
        using var cts = c.Token ? new CancellationTokenSource(PublishTimeout) : new CancellationTokenSource();
        var publish = TimedAsync(clock, () => PublishAsync(channel, "order-1", c.Token ? cts.Token : default));

        var closed = "not closed";
        if (c.CloseDuringAlarm)
        {
            await publish;
            var from = clock.Elapsed.TotalSeconds;
            var (outcome, at) = await TimedAsync(clock, () => connection.CloseAsync(TimeSpan.FromSeconds(10)));
            closed = $"{outcome} after {at - from:F1} s";
        }
        await Task.Delay(Hold - clock.Elapsed);
        var openBefore = connection.IsOpen;
        var before = (await watch.QueueDeclarePassiveAsync("orders")).MessageCount;
        var clearedAt = clock.Elapsed.TotalSeconds;
        await CtlAsync(rabbit, "set_vm_memory_high_watermark", "0.6");
        var clearReturnedAt = clock.Elapsed.TotalSeconds;                         // the command itself takes a few seconds

        var (result, endedAt) = await publish.WaitAsync(TimeSpan.FromSeconds(60));
        await Task.Delay(TimeSpan.FromSeconds(30));
        var after = (await watch.QueueDeclarePassiveAsync("orders")).MessageCount;
        await connection.DisposeAsync();
        return new Result(c, alarms.Replace("\n", " "), blockedAt, result, endedAt, clearedAt, clearReturnedAt, before, after, closed, openBefore);
    }

    static ValueTask PublishAsync(IChannel channel, string body, CancellationToken ct) =>
        channel.BasicPublishAsync("", "orders", mandatory: false, new BasicProperties { Persistent = true }, Encoding.UTF8.GetBytes(body), ct);

    static async Task<(string Outcome, double At)> TimedAsync(Stopwatch clock, Func<ValueTask> call) => await TimedAsync(clock, () => call().AsTask());

    static async Task<(string Outcome, double At)> TimedAsync(Stopwatch clock, Func<Task> call)
    {
        var outcome = "completed";
        try { await call(); }
        catch (Exception e) { outcome = e.GetType().Name; }
        return (outcome, clock.Elapsed.TotalSeconds);
    }

    static async Task<string> CtlAsync(RabbitMqContainer rabbit, params string[] args)
    {
        var r = await rabbit.ExecAsync(["rabbitmqctl", "-q", .. args]);
        return r.ExitCode == 0 ? r.Stdout : throw new InvalidOperationException(r.Stderr);
    }
}
