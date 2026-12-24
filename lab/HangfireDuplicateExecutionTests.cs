using System.Diagnostics;
using Hangfire.Common;
using Hangfire.PostgreSql;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace Hangfire.Tests;

// When does a Hangfire job run more than once? Hangfire.Core 1.8.25 + Hangfire.NetCore 1.8.25 + Hangfire.PostgreSql 1.21.1
// on PostgreSQL 17. Every job writes one row (its "side effect") as its first statement, so the number of rows is the
// number of times the job body ran. Every server has one worker. Shortened settings, all said in the logs:
// QueuePollInterval 1 s (default 15 s), SchedulePollingInterval 1 s (default 15 s), and in tests 1 and 2
// InvisibilityTimeout 10 s (default 30 min).
//  1. A worker process (server A, a child process) is killed with SIGKILL while the job runs, after its side effect.
//     Server B is started. Does B run the job again, and when? With UseSlidingInvisibilityTimeout off (the default)
//     and on.
//  2. A job that takes 25 s, longer than the 10 s InvisibilityTimeout, on two healthy servers A and B. Is it started a
//     second time while the first run is still going? Sliding off, sliding on, and sliding off with a job that honours
//     its CancellationToken.
//  3. Graceful shutdown (IHost.StopAsync) while a job that honours its CancellationToken runs, with the default
//     InvisibilityTimeout. Is the token cancelled, is the job re-queued, and does it run again after a restart?
//  4. A job that always throws: [AutomaticRetry(Attempts = 3, DelaysInSeconds = { 2, 4, 6 })]. How many runs, how far
//     apart? And with no attribute, what delay does the global AutomaticRetryAttribute pick for the first retry?
public sealed class HangfireDuplicateExecutionTests(HangfireDuplicateExecutionTests.Db db, ITestOutputHelper output)
    : IClassFixture<HangfireDuplicateExecutionTests.Db>
{
    public sealed class Db : IAsyncLifetime
    {
        public readonly PostgreSqlContainer Postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        public async Task InitializeAsync() { await Postgres.StartAsync(); await Effects.CreateTableAsync(Postgres.GetConnectionString()); }
        public Task DisposeAsync() => Postgres.DisposeAsync().AsTask();
    }

    static readonly TimeSpan Invisibility = TimeSpan.FromSeconds(10);
    string Pg => db.Postgres.GetConnectionString();
    void Log(string line) => output.WriteLine(line);

    static string S(TimeSpan t) => $"{t.TotalSeconds:0.0} s";
    static string At(DateTime t, DateTime t0) => S(t - t0);

    async Task<List<Execution>> WaitForAsync(string key, Func<List<Execution>, bool> done, TimeSpan max)
    {
        var sw = Stopwatch.StartNew();
        while (true)
        {
            var e = await Effects.ForAsync(Pg, key);
            if (done(e) || sw.Elapsed > max) return e;
            await Task.Delay(100);
        }
    }

    static string StateOf(JobStorage storage, string jobId)
    {
        using var c = storage.GetConnection();
        return c.GetStateData(jobId)?.Name ?? "(none)";
    }

    static async Task<string> WaitForStateAsync(JobStorage storage, string jobId, string state, TimeSpan max)
    {
        var sw = Stopwatch.StartNew();
        string current;
        while ((current = StateOf(storage, jobId)) != state && sw.Elapsed < max) await Task.Delay(100);
        return current;
    }

    // "Enqueued 0.0 s, Processing(A) 0.1 s, ..." from the job's state history, oldest first.
    static string History(JobStorage storage, string jobId, DateTime t0)
    {
        var details = storage.GetMonitoringApi().JobDetails(jobId);
        return string.Join(", ", details.History.AsEnumerable().Reverse().Select(h =>
        {
            var server = h.Data != null && h.Data.TryGetValue("ServerId", out var id) ? $"({id.Split(':')[0]})" : "";
            return $"{h.StateName}{server} {At(h.CreatedAt, t0)}";
        }));
    }

    void LogExecutions(List<Execution> executions, DateTime t0)
    {
        foreach (var e in executions)
            Log($"  run {e.Number} on {e.Server}: started {At(e.StartedAt, t0)}, ended {(e.EndedAt is { } x ? At(x, t0) : "never")}" +
                $" ({e.Outcome ?? "no end recorded"}){(e.TokenCancelledAt is { } c ? $", token cancelled at {At(c, t0)}" : "")}");
    }

    void LogHangfire(HangfireLog logs)
    {
        var lines = logs.Lines.ToList();
        Log($"  hangfire warnings/errors: {lines.Count}{(lines.Count == 0 ? "" : " " + string.Join(" | ", lines.Distinct().Take(6)))}");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Worker_process_is_killed_while_the_job_runs(bool sliding)
    {
        var schema = sliding ? "kill_sliding" : "kill_fixed";
        var key = schema;
        var storage = Jobs.Storage(Pg, schema, Invisibility, sliding);  // installs the schema before the child starts

        var child = Process.Start(new ProcessStartInfo("dotnet",
            ["exec", typeof(Jobs).Assembly.Location, "crash-worker", Pg, schema, sliding.ToString(), ((int)Invisibility.TotalSeconds).ToString()])
        {
            RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false
        })!;
        child.ErrorDataReceived += (_, _) => { };
        child.BeginErrorReadLine();
        var logs = Jobs.Log;
        logs.Lines.Clear();
        try
        {
            var ready = await child.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(90));
            Assert.Equal("ready", ready);

            var client = new BackgroundJobClient(storage);
            var t0 = DateTime.UtcNow;
            var jobId = client.Enqueue(() => Jobs.Hold(key, 120, 1, false, null!, CancellationToken.None));
            var first = await WaitForAsync(key, e => e.Count >= 1, TimeSpan.FromSeconds(60));
            Assert.Single(first);
            await Task.Delay(TimeSpan.FromSeconds(3));  // A is in the middle of the job; its side effect is written

            var stateAtKill = StateOf(storage, jobId);
            var queueAtKill = await Effects.QueueRowAsync(Pg, schema, jobId);
            child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync();
            var killedAt = DateTime.UtcNow;

            using var host = Jobs.BuildHost(Pg, storage, "B");
            await host.StartAsync();
            var hostUp = DateTime.UtcNow;

            var executions = await WaitForAsync(key, e => e.Count >= 2 && e[1].EndedAt != null, TimeSpan.FromSeconds(90));
            var finalState = await WaitForStateAsync(storage, jobId, "Succeeded", TimeSpan.FromSeconds(10));
            await Task.Delay(TimeSpan.FromSeconds(3));  // anything after that?
            executions = await Effects.ForAsync(Pg, key);
            var queueAtEnd = await Effects.QueueRowAsync(Pg, schema, jobId);
            var history = History(storage, jobId, t0);
            await host.StopAsync();

            var run1 = executions[0];
            var run2 = executions.Count > 1 ? executions[1] : null;
            Log($"Kill: UseSlidingInvisibilityTimeout={sliding}, InvisibilityTimeout {S(Invisibility)}, QueuePollInterval 1 s; job holds 120 s on its first run, 1 s after");
            Log($"  first run started on A at {At(run1.StartedAt, t0)} (t0 = enqueue); A killed at {At(killedAt, t0)}; B started at {At(hostUp, t0)}");
            Log($"  sampled at the kill: state {stateAtKill}, queue {queueAtKill}");
            LogExecutions(executions, t0);
            if (run2 != null)
                Log($"  second run started {S(run2.StartedAt - killedAt)} after the kill, {S(run2.StartedAt - run1.StartedAt)} after the first run started");
            Log($"  side effects: {executions.Count}; final state {finalState}; queue at end: {queueAtEnd}");
            Log($"  history: {history}");
            LogHangfire(logs);

            Assert.Equal("Processing", stateAtKill);
            Assert.Equal("row, fetchedat set (invisible)", queueAtKill);
            Assert.Equal(2, executions.Count);           // the side effect happened twice
            Assert.Equal("a", run1.Server);  // Hangfire lower-cases the server name in the server id
            Assert.Equal("b", run2!.Server);
            Assert.Equal("completed", run2.Outcome);
            Assert.Equal("Succeeded", finalState);
            Assert.Equal("no row", queueAtEnd);
            // Not before the invisibility timeout: counted from the fetch (fixed) or from the last keep-alive (sliding),
            // which is at most InvisibilityTimeout / 5 before the kill. 1 s slack: the SQL interval is whole seconds.
            if (sliding) Assert.True(run2.StartedAt - killedAt >= Invisibility - Invisibility / 5 - TimeSpan.FromSeconds(1));
            else Assert.True(run2.StartedAt - run1.StartedAt >= Invisibility - TimeSpan.FromSeconds(1));
        }
        finally
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Job_runs_longer_than_the_invisibility_timeout(bool sliding, bool honourToken)
    {
        var schema = $"long_{(sliding ? "sliding" : "fixed")}_{(honourToken ? "token" : "notoken")}";
        var key = schema;
        const int hold = 25;
        var storage = Jobs.Storage(Pg, schema, Invisibility, sliding);
        var logs = Jobs.Log;
        logs.Lines.Clear();

        using var a = Jobs.BuildHost(Pg, storage, "A");
        await a.StartAsync();
        var client = new BackgroundJobClient(storage);
        var t0 = DateTime.UtcNow;
        var jobId = client.Enqueue(() => Jobs.Hold(key, hold, hold, honourToken, null!, CancellationToken.None));
        Assert.Single(await WaitForAsync(key, e => e.Count >= 1, TimeSpan.FromSeconds(30)));

        using var b = Jobs.BuildHost(Pg, storage, "B");  // a second, idle server
        await b.StartAsync();
        var bStarted = DateTime.UtcNow;

        // Until the queue row is gone and every run has ended, or 70 s.
        var sw = Stopwatch.StartNew();
        List<Execution> executions;
        string queue;
        while (true)
        {
            executions = await Effects.ForAsync(Pg, key);
            queue = await Effects.QueueRowAsync(Pg, schema, jobId);
            if ((queue == "no row" && executions.All(e => e.EndedAt != null)) || sw.Elapsed > TimeSpan.FromSeconds(70)) break;
            await Task.Delay(200);
        }
        var windowEnded = DateTime.UtcNow;
        var state = StateOf(storage, jobId);
        var history = History(storage, jobId, t0);
        var countInWindow = executions.Count;
        await Task.WhenAll(a.StopAsync(), b.StopAsync());
        executions = await Effects.ForAsync(Pg, key);

        var overlaps = executions.Skip(1).Count(e => executions.Any(o => o.Number < e.Number && e.StartedAt < (o.EndedAt ?? DateTime.MaxValue)));
        Log($"Long job: UseSlidingInvisibilityTimeout={sliding}, InvisibilityTimeout {S(Invisibility)}, job holds {hold} s and {(honourToken ? "honours" : "ignores")} its CancellationToken; servers A and B, one worker each");
        Log($"  B started at {At(bStarted, t0)}; watched until {At(windowEnded, t0)} (t0 = enqueue), {S(windowEnded - bStarted)} after B started: {countInWindow} runs; queue {queue}; state {state}");
        LogExecutions(executions, t0);
        Log($"  runs that started while an earlier run was still going: {overlaps}");
        Log($"  history: {history}");
        LogHangfire(logs);

        if (sliding)
        {
            Assert.Equal(1, countInWindow);  // the keep-alive kept the row invisible: one run
            Assert.Equal("Succeeded", state);
        }
        else
        {
            Assert.True(countInWindow >= 2);
            Assert.True(executions[1].StartedAt - executions[0].StartedAt >= Invisibility - TimeSpan.FromSeconds(1));
            if (!honourToken) Assert.True(overlaps >= 1);  // two copies of the job body ran at the same time
            else
            {
                Assert.Equal("cancelled", executions[0].Outcome);
                Assert.Equal("Processing", state);  // still being restarted when the watch window ended
            }
        }
    }

    [Fact]
    public async Task Graceful_shutdown_while_the_job_runs()
    {
        const string schema = "shutdown";
        const string key = schema;
        // Default InvisibilityTimeout (30 min) and no sliding: a re-run within seconds cannot come from the timeout.
        var storage = Jobs.Storage(Pg, schema, TimeSpan.FromMinutes(30), sliding: false);
        var logs = Jobs.Log;
        logs.Lines.Clear();

        var a = Jobs.BuildHost(Pg, storage, "A");
        await a.StartAsync();
        var client = new BackgroundJobClient(storage);
        var t0 = DateTime.UtcNow;
        var jobId = client.Enqueue(() => Jobs.Hold(key, 60, 1, true, null!, CancellationToken.None));
        Assert.Single(await WaitForAsync(key, e => e.Count >= 1, TimeSpan.FromSeconds(30)));
        await Task.Delay(TimeSpan.FromSeconds(2));

        var stopAt = DateTime.UtcNow;
        var stopping = Stopwatch.StartNew();
        await a.StopAsync();
        var stopTook = stopping.Elapsed;
        a.Dispose();
        var afterStop = await Effects.ForAsync(Pg, key);
        var stateAfterStop = StateOf(storage, jobId);
        var queueAfterStop = await Effects.QueueRowAsync(Pg, schema, jobId);
        var logsAfterStop = logs.Lines.ToList();

        await Task.Delay(TimeSpan.FromSeconds(3));  // nothing runs while no server is up
        var whileDown = (await Effects.ForAsync(Pg, key)).Count;

        var restartAt = DateTime.UtcNow;
        using var a2 = Jobs.BuildHost(Pg, storage, "A-restarted");
        await a2.StartAsync();
        var executions = await WaitForAsync(key, e => e.Count >= 2 && e[1].EndedAt != null, TimeSpan.FromSeconds(30));
        var finalState = await WaitForStateAsync(storage, jobId, "Succeeded", TimeSpan.FromSeconds(10));
        var history = History(storage, jobId, t0);
        await a2.StopAsync();

        var run1 = executions[0];
        Log("Shutdown: default InvisibilityTimeout (30 min), no sliding; job holds 60 s on its first run (1 s after) and honours its CancellationToken");
        Log($"  StopAsync called at {At(stopAt, t0)} (t0 = enqueue), returned after {S(stopTook)}");
        Log($"  after stop: state {stateAfterStop}, queue {queueAfterStop}; runs {afterStop.Count}; runs while no server was up: {whileDown}");
        Log($"  restarted at {At(restartAt, t0)}");
        LogExecutions(executions, t0);
        if (run1.TokenCancelledAt is { } c) Log($"  first run's token was cancelled {S(c - stopAt)} after StopAsync was called");
        if (executions.Count > 1) Log($"  second run started {S(executions[1].StartedAt - restartAt)} after the restart");
        Log($"  side effects: {executions.Count}; final state {finalState}");
        Log($"  history: {history}");
        Log($"  hangfire warnings at stop: {string.Join(" | ", logsAfterStop.Distinct().Take(4))}");

        Assert.Equal("cancelled", run1.Outcome);
        Assert.NotNull(run1.TokenCancelledAt);
        Assert.Equal("Processing", stateAfterStop);                  // the state is not changed
        Assert.Equal("row, fetchedat NULL (visible)", queueAfterStop); // but the queue row is released at once
        Assert.Equal(1, whileDown);
        Assert.Equal(2, executions.Count);
        Assert.Equal("completed", executions[1].Outcome);
        Assert.Equal("Succeeded", finalState);
        Assert.True(executions[1].StartedAt - restartAt < TimeSpan.FromMinutes(1));  // not the 30 min timeout
    }

    [Fact]
    public async Task Job_that_throws_is_retried()
    {
        const string schema = "retry";
        var storage = Jobs.Storage(Pg, schema, TimeSpan.FromMinutes(30), sliding: false);
        var logs = Jobs.Log;
        logs.Lines.Clear();
        using var host = Jobs.BuildHost(Pg, storage, "A");
        await host.StartAsync();
        var client = new BackgroundJobClient(storage);

        // Short schedule: Attempts = 3, DelaysInSeconds = { 2, 4, 6 }, SchedulePollingInterval 1 s.
        const string key = "retry_short";
        var t0 = DateTime.UtcNow;
        var jobId = client.Enqueue(() => Jobs.FailsWithShortRetries(key, null!));
        var state = await WaitForStateAsync(storage, jobId, "Failed", TimeSpan.FromSeconds(60));
        await Task.Delay(TimeSpan.FromSeconds(8));  // a fifth run would come within 8 s
        var executions = await Effects.ForAsync(Pg, key);
        var history = History(storage, jobId, t0);
        var gaps = executions.Zip(executions.Skip(1), (x, y) => y.StartedAt - x.StartedAt).ToList();

        // Default: no attribute, so the global AutomaticRetryAttribute. Five jobs, each fails once; read the delay it picked.
        var defaults = new List<(string Reason, double Delay)>();
        var ids = Enumerable.Range(1, 5).Select(i => client.Enqueue(() => Jobs.FailsWithDefaultRetries($"retry_default_{i}", null!))).ToList();
        foreach (var id in ids)
        {
            var s = await WaitForStateAsync(storage, id, "Scheduled", TimeSpan.FromSeconds(30));
            using var c = storage.GetConnection();
            var data = c.GetStateData(id);
            if (s == "Scheduled" && data != null)
            {
                var delay = JobHelper.DeserializeDateTime(data.Data["EnqueueAt"]) - JobHelper.DeserializeDateTime(data.Data["ScheduledAt"]);
                defaults.Add((data.Reason, delay.TotalSeconds));
            }
            client.Delete(id);
        }
        await host.StopAsync();

        // The default delay function from AutomaticRetryAttribute.cs: (attempt - 1)^4 + 15 + random.Next(30) * attempt seconds.
        var formula = Enumerable.Range(1, 10).Select(n => (Min: Math.Pow(n - 1, 4) + 15, Max: Math.Pow(n - 1, 4) + 15 + 29 * n)).ToList();

        Log("Retry: job throws on every run; [AutomaticRetry(Attempts = 3, DelaysInSeconds = { 2, 4, 6 })]; SchedulePollingInterval 1 s");
        LogExecutions(executions, t0);
        Log($"  runs: {executions.Count}; gaps between starts: {string.Join(", ", gaps.Select(g => $"{g.TotalSeconds:0.00} s"))}; final state {state}");
        Log($"  history: {history}");
        Log($"  default retry, first failure of 5 jobs: {string.Join("; ", defaults.Select(d => $"{d.Delay:0} s ({d.Reason})"))}");
        Log($"  default formula range per attempt (s): {string.Join(", ", formula.Select((f, i) => $"#{i + 1} {f.Min:0}-{f.Max:0}"))}");
        Log($"  default formula, all 10 retries: {formula.Sum(f => f.Min) / 3600:0.0} to {formula.Sum(f => f.Max) / 3600:0.0} hours");
        LogHangfire(logs);

        Assert.Equal("Failed", state);
        Assert.Equal(4, executions.Count);  // the first run and 3 retries: 4 side effects
        // Not earlier than the delay, minus 1 s: the "schedule" set's score is whole Unix seconds (JobHelper.ToTimestamp).
        for (var i = 0; i < gaps.Count; i++) Assert.True(gaps[i] >= TimeSpan.FromSeconds(new[] { 2, 4, 6 }[i] - 1));
        Assert.Equal(5, defaults.Count);
        Assert.All(defaults, d => Assert.StartsWith("Retry attempt 1 of 10", d.Reason));
        Assert.All(defaults, d => Assert.InRange(d.Delay, 14.5, 44.5));
    }
}
