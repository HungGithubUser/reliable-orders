using System.Net;
using Hangfire;
using Hangfire.PostgreSql;
// >>> printed: retries 4
using Microsoft.Extensions.Http.Resilience;   // for DisableForUnsafeHttpMethods
// <<<
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Polly;
using Polly.Retry;
using StackExchange.Redis;
using Testcontainers.PostgreSql;
using Testcontainers.Redis;
using Xunit;
using Xunit.Abstractions;

// >>> printed: retries 8
/// Allows retries only while they stay under a fraction of recent requests (plus a small floor).
public sealed class RetryBudget(double ratio = 0.1, int minRetriesPerSecond = 10, TimeSpan? window = null)
{
    private readonly TimeSpan _window = window ?? TimeSpan.FromSeconds(10);
    private readonly Queue<long> _requests = new(), _retries = new();
    private readonly Lock _gate = new();

    public void Deposit() { lock (_gate) { Trim(); _requests.Enqueue(Environment.TickCount64); } }

    public bool TryWithdraw()
    {
        lock (_gate)
        {
            Trim();
            var allowed = _requests.Count * ratio + minRetriesPerSecond * _window.TotalSeconds;
            if (_retries.Count + 1 > allowed) return false;
            _retries.Enqueue(Environment.TickCount64);
            return true;
        }
    }

    private void Trim()
    {
        var cutoff = Environment.TickCount64 - (long)_window.TotalMilliseconds;
        while (_requests.TryPeek(out var t) && t < cutoff) _requests.Dequeue();
        while (_retries.TryPeek(out var t) && t < cutoff) _retries.Dequeue();
    }
}
// <<<

public class PaymentsClient(HttpClient http) { public HttpClient Http => http; }

static class Printed
{
    static bool IsTransient(Exception? e) => e is TimeoutException or HttpRequestException;

    public static void HangfireStorage(HostApplicationBuilder builder, string connectionString)
    {
// >>> printed: hangfire 1
  builder.Services.AddHangfire(c => c.UsePostgreSqlStorage(
      o => o.UseNpgsqlConnection(connectionString),
      new PostgreSqlStorageOptions
      {
          UseSlidingInvisibilityTimeout = true,             // default false
          InvisibilityTimeout = TimeSpan.FromMinutes(5),    // second deploy; default 30 min
      }));
// <<<
    }
    public static void Http4(HostApplicationBuilder builder)
    {
// >>> printed: retries 4
builder.Services.AddHttpClient<PaymentsClient>()
    .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());
// <<<
    }
    public static void Http7(HostApplicationBuilder builder)
    {
// >>> printed: retries 7
builder.Services.AddHttpClient<PaymentsClient>()
    .AddStandardResilienceHandler(o =>
    {
        o.AttemptTimeout.Timeout = TimeSpan.FromMilliseconds(800);   // p99.9 is ~500 ms
        o.TotalRequestTimeout.Timeout = TimeSpan.FromSeconds(5);     // our own API promises 6 s
        o.Retry.MaxRetryAttempts = 2;
        o.Retry.Delay = TimeSpan.FromMilliseconds(200);
        o.Retry.DisableForUnsafeHttpMethods();
    });
// <<<
    }
    public static async Task Polly5(string message, Func<string, CancellationToken, Task> HandleAsync, CancellationToken ct)
    {
// >>> printed: retries 5
var pipeline = new ResiliencePipelineBuilder()
    .AddRetry(new RetryStrategyOptions
    {
        ShouldHandle = new PredicateBuilder().Handle<Exception>(IsTransient),
        BackoffType = DelayBackoffType.Exponential,
        UseJitter = true,
        MaxRetryAttempts = 4,
        Delay = TimeSpan.FromMilliseconds(200),
    })
    .Build();

await pipeline.ExecuteAsync(async token => await HandleAsync(message, token), ct);
// <<<
    }
    public static ResiliencePipeline Budget(RetryBudget budget) => new ResiliencePipelineBuilder()
// >>> printed: retries 8
// Deposit once per request; withdraw once per retry. ShouldHandle also runs after the last attempt, so skip it there.
.AddRetry(new RetryStrategyOptions
{
    MaxRetryAttempts = 3,
    ShouldHandle = args => ValueTask.FromResult(args.AttemptNumber < 3 && IsTransient(args.Outcome.Exception) && budget.TryWithdraw()),
})
// <<<
        .Build();
    public static async Task RecoveryLoop(IDatabase db, string consumer, TimeSpan minIdle, TimeSpan pause, Func<StreamEntry, CancellationToken, Task> handle, CancellationToken ct)
    {
// >>> printed: redis 1
const int maxDeliveries = 5;
RedisValue cursor = "0-0";
while (!ct.IsCancellationRequested)
{
    // one at a time: a claimed message's idle clock starts now, also while it waits its turn
    var r = await db.StreamAutoClaimAsync("orders", "g", consumer, (long)minIdle.TotalMilliseconds, cursor, count: 1);
    cursor = r.NextStartId;                        // the next call continues here; "0-0" starts over
    foreach (var entry in r.ClaimedEntries)
    {
        try
        {
            var info = await db.StreamPendingMessagesAsync("orders", "g", 1, consumer, minId: entry.Id, maxId: entry.Id);
            if (info.Length == 0) continue;        // acked or claimed by another consumer meanwhile
            var deliveries = info[0].DeliveryCount;
            if (deliveries > maxDeliveries || deliveries == int.MinValue)
            {
                var tx = db.CreateTransaction();
                _ = tx.StreamAddAsync("orders:dead", [.. entry.Values,
                    new NameValueEntry("source-id", entry.Id), new NameValueEntry("deliveries", deliveries)]);
                _ = tx.StreamAcknowledgeAsync("orders", "g", entry.Id);
                await tx.ExecuteAsync();
                continue;
            }
            await handle(entry, ct);               // idempotent; give it a timeout shorter than minIdle
            await db.StreamAcknowledgeAsync("orders", "g", entry.Id);
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            Console.WriteLine($"{entry.Id} failed: {e.Message}"); // no ack: it is claimed again after minIdle
        }
    }
    if (cursor == "0-0") await Task.Delay(pause, ct);
}
// <<<
    }
    public static async Task StopHost(CancellationToken stoppingToken, Func<Task> work)
    {
        try { await work(); }
// >>> printed: backgroundservice 3
catch (Exception) when (!stoppingToken.IsCancellationRequested)
{
    Environment.ExitCode = 1;   // .NET 10 and earlier: the host would exit with 0
    throw;
}
// <<<
    }
}

public static class Job
{
    public static int Runs; public static string? Log;
    public static async Task Work(int seconds) { Interlocked.Increment(ref Runs); await Task.Delay(TimeSpan.FromSeconds(seconds)); }
}
class CountingHandler : HttpMessageHandler
{
    public int Calls;
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage r, CancellationToken ct) { Calls++; return Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)); }
}

public class MiscRuns(ITestOutputHelper output)
{
    [Fact]
    public async Task Hangfire_setup_runs_a_job_longer_than_the_timeout_once()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build(); await pg.StartAsync();
        var builder = Host.CreateApplicationBuilder();
        Printed.HangfireStorage(builder, pg.GetConnectionString());
        builder.Services.AddHangfireServer(o => o.ServerName = "one"); builder.Services.AddHangfireServer(o => o.ServerName = "two");
        using var host = builder.Build(); await host.StartAsync();
        var jobs = host.Services.GetRequiredService<IBackgroundJobClient>();
        jobs.Enqueue(() => Job.Work(400));                       // 6 min 40 s, the timeout is 5 min
        await Task.Delay(TimeSpan.FromSeconds(420));
        await using var db = NpgsqlDataSource.Create(pg.GetConnectionString());
        await using var c = db.CreateCommand("select string_agg(statename, ',') from hangfire.job"); var state = await c.ExecuteScalarAsync();
        output.WriteLine($"runs {Job.Runs}, state {state}"); await host.StopAsync();
        Assert.Equal((1, "Succeeded"), (Job.Runs, (string?)state));
    }

    [Fact]
    public async Task Http_handlers_start_and_retry()
    {
        foreach (var (name, add) in new (string, Action<HostApplicationBuilder>)[] { ("one line", Printed.Http4), ("timeouts", Printed.Http7) })
        {
            var builder = Host.CreateApplicationBuilder(); var h = new CountingHandler();
            add(builder); builder.Services.ConfigureHttpClientDefaults(x => x.ConfigurePrimaryHttpMessageHandler(() => h));
            using var host = builder.Build(); var client = host.Services.GetRequiredService<PaymentsClient>().Http;
            await client.GetAsync("http://x/"); var gets = h.Calls; h.Calls = 0;
            await client.PostAsync("http://x/", null); output.WriteLine($"{name}: GET {gets} calls, POST {h.Calls} calls");
            Assert.Equal(1, h.Calls); Assert.True(gets > 1);
        }
        var n = 0; await Printed.Polly5("m", (_, _) => ++n < 3 ? throw new TimeoutException() : Task.CompletedTask, default); Assert.Equal(3, n);
        var budget = new RetryBudget(0.5, 0, TimeSpan.FromMinutes(5)); for (var i = 0; i < 4; i++) budget.Deposit(); var p = Printed.Budget(budget); n = 0;
        await Assert.ThrowsAsync<TimeoutException>(async () => await p.ExecuteAsync(_ => { n++; throw new TimeoutException(); }));
        output.WriteLine($"budget of 2 retries: {n} calls"); Assert.Equal(3, n);
    }

    [Fact]
    public async Task Redis_recovery_loop()
    {
        await using var redis = new RedisBuilder("redis:8.12.2-alpine").Build(); await redis.StartAsync();
        await using var mux = await ConnectionMultiplexer.ConnectAsync(redis.GetConnectionString()); var db = mux.GetDatabase();
        await db.StreamCreateConsumerGroupAsync("orders", "g", "0-0", createStream: true);
        foreach (var s in new[] { "good", "bad", "good2" }) await db.StreamAddAsync("orders", "v", s);
        await db.StreamReadGroupAsync("orders", "g", "crashed", ">", 10);
        var seen = new List<string>(); using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        var end = await Record.ExceptionAsync(() => Printed.RecoveryLoop(db, "b", TimeSpan.FromMilliseconds(500), TimeSpan.FromMilliseconds(100),
            (e, _) => { var v = (string)e["v"]!; seen.Add(v); return v == "bad" ? throw new Exception("bad") : Task.CompletedTask; }, stop.Token));
        output.WriteLine($"{string.Join(",", seen)}; dead {await db.StreamLengthAsync("orders:dead")}; pending {(await db.StreamPendingAsync("orders", "g")).PendingMessageCount}; ended with {end?.GetType().Name}");
        Assert.Equal((1, 1, 4), (seen.Count(x => x == "good"), seen.Count(x => x == "good2"), seen.Count(x => x == "bad")));
        Assert.Equal(1, await db.StreamLengthAsync("orders:dead"));
    }
}
