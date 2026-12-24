using System.Collections.Concurrent;
using System.Diagnostics;
using DotNet.Testcontainers.Builders;
using Hangfire;
using Hangfire.PostgreSql;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

[assembly: CollectionBehavior(MaxParallelThreads = 3)] // the cases mostly wait; one class = one case at a time

namespace Lab;

// Does the queue of Hangfire.PostgreSql still work with Npgsql.EnableLegacyTimestampBehavior? Servers A and B are child
// processes with their own TZ and switch. This process never sets the switch; it creates the schema, enqueues and reads.
public abstract class Cases(ITestOutputHelper output)
{
    protected const string U = "Etc/UTC", Ams = "Europe/Amsterdam", Ny = "America/New_York";
    protected readonly ITestOutputHelper Out = output;

    protected async Task Long(string name, bool legacy, bool sliding, string process, string db, string session, int runs, bool rowLeft)
    {
        await using var lab = await Rig.StartAsync(Out, name, legacy, sliding, process, db, session);
        var id = lab.Client.Enqueue(() => Jobs.Hold("job", 25, 25, false, null!, CancellationToken.None));
        await lab.StartServer("A"); await lab.WaitForRuns(1, 20); await lab.StartServer("B");
        await lab.Watch(60);
        var r = await lab.Report(id);
        Assert.Equal(runs, r.Runs.Count);
        Assert.Equal(rowLeft ? 1 : 0, r.RowsLeft);
        Assert.Equal("Succeeded", r.State);
        if (sliding) Assert.Equal(rowLeft, lab.Warnings > 0);
    }
}

public sealed class LongJobs1(ITestOutputHelper o) : Cases(o)
{
    [Trait("Group", "long1")]
    [Theory]
    [InlineData("long-1", true, true, U, U, "", 1, false)]
    [InlineData("long-2", true, true, Ams, U, "", 2, true)]
    [InlineData("long-3", true, true, U, Ams, "", 2, true)]
    [InlineData("long-4", true, true, Ny, U, "", 2, true)]
    [InlineData("long-5", true, true, Ams, Ams, "", 1, false)]
    [InlineData("long-6", true, true, U, Ams, "UTC", 1, false)]
    [InlineData("long-7", true, true, Ams, U, Ams, 1, false)]
    public Task Long1(string name, bool legacy, bool sliding, string process, string db, string session, int runs, bool rowLeft) =>
        Long(name, legacy, sliding, process, db, session, runs, rowLeft);
}

public sealed class LongJobs2(ITestOutputHelper o) : Cases(o)
{
    [Trait("Group", "long2")]
    [Theory]
    [InlineData("long-8", true, true, Ams, U, "UTC", 2, true)]
    [InlineData("long-9", false, true, Ams, U, "", 1, false)]
    [InlineData("long-10", false, true, U, Ams, "", 1, false)]
    [InlineData("long-11", true, false, U, U, "", 2, false)]
    [InlineData("long-12", true, false, Ams, U, "", 2, true)]
    [InlineData("long-13", false, false, Ams, U, "", 2, false)]
    public Task Long2(string name, bool legacy, bool sliding, string process, string db, string session, int runs, bool rowLeft) =>
        Long(name, legacy, sliding, process, db, session, runs, rowLeft);
}

public sealed class OtherJobs(ITestOutputHelper o) : Cases(o)
{
    [Trait("Group", "other")]
    [Theory]
    [InlineData("token-1", U, false)]
    [InlineData("token-2", Ams, true)]
    public async Task Honours_token(string name, string process, bool broken)
    {
        await using var lab = await Rig.StartAsync(Out, name, true, true, process, U, "");
        var id = lab.Client.Enqueue(() => Jobs.Hold("job", 25, 25, true, null!, CancellationToken.None));
        await lab.StartServer("A"); await lab.WaitForRuns(1, 20); await lab.StartServer("B");
        await lab.Watch(50);
        var r = await lab.Report(id);
        if (broken) { Assert.True(r.Runs.Count >= 3); Assert.DoesNotContain(r.Runs, x => x.Outcome == "completed"); }
        else { Assert.Single(r.Runs); Assert.Equal("Succeeded", r.State); }
    }

    [Trait("Group", "other")]
    [Theory]
    [InlineData("crash-1", true, U, false)]
    [InlineData("crash-2", true, Ams, true)]
    [InlineData("crash-3", false, Ams, false)]
    public async Task Killed_worker(string name, bool legacy, string process, bool broken)
    {
        await using var lab = await Rig.StartAsync(Out, name, legacy, true, process, U, "");
        var id = lab.Client.Enqueue(() => Jobs.Hold("job", 60, 1, false, null!, CancellationToken.None));
        await lab.StartServer("A"); await lab.WaitForRuns(1, 20); await lab.StartServer("B");
        await lab.Watch(5);
        lab.Mark("SIGKILL A"); lab.Signal("A", "KILL");
        await lab.Watch(35);
        var r = await lab.Report(id);
        Assert.Equal(2, r.Runs.Count);
        Assert.Equal("Succeeded", r.State);
        Assert.InRange(r.Runs[1].Started - lab.Marked, 0, 15);
        Assert.Equal(broken ? 1 : 0, r.RowsLeft);
    }

    [Trait("Group", "other")]
    [Theory]
    [InlineData("stop-1", true, U, false)]
    [InlineData("stop-2", true, Ams, true)]
    [InlineData("stop-3", false, Ams, false)]
    public async Task Graceful_stop(string name, bool legacy, string process, bool broken)
    {
        await using var lab = await Rig.StartAsync(Out, name, legacy, true, process, U, "");
        var id = lab.Client.Enqueue(() => Jobs.Hold("job", 60, 1, true, null!, CancellationToken.None));
        await lab.StartServer("A"); await lab.WaitForRuns(1, 20); await lab.StartServer("B");
        lab.Mark("SIGTERM A"); lab.Signal("A", "TERM");
        await lab.Watch(30);
        var r = await lab.Report(id);
        Assert.Equal(2, r.Runs.Count);
        var gap = r.Runs[1].Started - lab.Marked;
        if (broken) Assert.True(gap > 4, $"gap {gap}"); else Assert.True(gap <= 4, $"gap {gap}");
    }

    [Trait("Group", "other")]
    [Theory]
    [InlineData("retry-1", true, U, false)]
    [InlineData("retry-2", true, Ams, true)]
    [InlineData("retry-3", false, Ams, false)]
    public async Task Retry_delay(string name, bool legacy, string process, bool broken)
    {
        await using var lab = await Rig.StartAsync(Out, name, legacy, true, process, U, "");
        var id = lab.Client.Enqueue(() => Jobs.ThrowsOnce("job", null!));
        await lab.StartServer("A"); await lab.WaitForRuns(1, 20); await lab.StartServer("B");
        await lab.Watch(55);
        var r = await lab.Report(id);
        Assert.Equal(2, r.Runs.Count);
        var gap = r.Runs[1].Started - r.Runs[0].Started;
        if (broken) Assert.InRange(gap, 9, 20); else Assert.True(gap >= 39, $"gap {gap}");
        Assert.Equal(broken, r.RowsLeft > 0);
    }

    [Trait("Group", "other")]
    [Theory]
    [InlineData("short-1", true, U, 0)]
    [InlineData("short-2", true, Ams, 3)]
    [InlineData("short-3", false, Ams, 3)]
    public async Task Short_jobs(string name, bool sliding, string process, int left)
    {
        await using var lab = await Rig.StartAsync(Out, name, true, sliding, process, U, "");
        var id = "";
        for (var i = 0; i < 3; i++) { var key = "job" + i; id = lab.Client.Enqueue(() => Jobs.Hold(key, 0, 0, false, null!, CancellationToken.None)); }
        await lab.StartServer("A"); await lab.WaitForRuns(3, 20); await lab.StartServer("B");
        await lab.Watch(35);
        var r = await lab.Report(id);
        Assert.Equal(3, r.Runs.Count);
        Assert.Equal(left, r.RowsLeft);
        if (left > 0) Assert.True(r.Fetches > 3);
    }

    [Trait("Group", "other")]
    [Fact]
    public async Task Probe()
    {
        await using var lab = await Rig.StartAsync(Out, "probe", true, false, U, U, "");
        const string jan = "2026-01-15 12:00:00+00", jul = "2026-07-15 12:00:00+00", fold1 = "2026-10-25 00:30:00+00", fold2 = "2026-10-25 01:30:00+00";
        foreach (var (process, session, instant, deleted) in new[]
        {
            ("Europe/London", "UTC", jan, true), ("Europe/London", "UTC", jul, false),
            (Ams, Ams, jul, true), (Ams, Ams, fold1, false), (Ams, Ams, fold2, true),
            ("Etc/UTC", "UTC", jan, true), ("Etc/UTC", "UTC", jul, true), ("Etc/UTC", "UTC", fold1, true), ("Etc/UTC", "UTC", fold2, true),
        })
            lab.Check(await lab.Child(process, "probe", lab.With(session), instant), $"deleted={deleted}");
        foreach (var (x, y, got) in new[] { ("UTC", "UTC", false), (Ams, Ams, false), (Ams, "UTC", true), ("UTC", Ams, false) })
        {
            await lab.Sql("DELETE FROM hangfire.lock");
            lab.Check(await lab.Child("Etc/UTC", "lock", lab.With(x), lab.With(y)), $"secondGotIt={got}");
        }
        Assert.Empty(lab.Wrong);
    }
}

public sealed record Run(string Key, string Server, double Started, double? Ended, string? Outcome);
public sealed record Result(List<Run> Runs, int RowsLeft, string? State, int Fetches);

public sealed class Rig : IAsyncDisposable
{
    ITestOutputHelper _out = null!; string _name = "", _process = "", _session = ""; bool _legacy, _sliding;
    PostgreSqlContainer _pg = null!; string _cs = "";
    readonly Dictionary<string, Process> _servers = new(); readonly ConcurrentQueue<string> _lines = new();
    readonly SortedSet<(long Id, double At)> _fetches = new(); CancellationTokenSource _stop = new(); Task _poll = Task.CompletedTask;
    public BackgroundJobClient Client = null!; public double Marked; public readonly List<string> Wrong = new();
    public int Warnings => _lines.Count(l => l.Contains("will not execute keep alive"));

    public static async Task<Rig> StartAsync(ITestOutputHelper o, string name, bool legacy, bool sliding, string process, string db, string session)
    {
        var r = new Rig { _out = o, _name = name, _legacy = legacy, _sliding = sliding, _process = process, _session = session };
        r._pg = new PostgreSqlBuilder("postgres:17-alpine").WithName($"d52-{name}-{Guid.NewGuid():N}"[..24]).WithCommand("-c", $"timezone={db}").Build();
        await r._pg.StartAsync();
        r._cs = r._pg.GetConnectionString();
        r.Client = new BackgroundJobClient(Jobs.Storage(r._cs, sliding));
        await r.Sql("CREATE TABLE executions (id bigserial PRIMARY KEY, job_key text, server text, started timestamptz, ended timestamptz, outcome text)");
        r._poll = Task.Run(r.Poll);
        return r;
    }

    public string With(string session) => session == "" ? _cs : _cs + ";Timezone=" + session;

    async Task Poll()
    {
        await using var c = new NpgsqlConnection(_cs); await c.OpenAsync();
        while (!_stop.IsCancellationRequested)
        {
            await using (var cmd = new NpgsqlCommand("SELECT id, extract(epoch FROM fetchedat)::float8 FROM hangfire.jobqueue WHERE fetchedat IS NOT NULL", c))
            await using (var r = await cmd.ExecuteReaderAsync())
                while (await r.ReadAsync()) lock (_fetches) _fetches.Add((r.GetInt64(0), r.GetDouble(1)));
            await Task.Delay(200);
        }
    }

    Process Launch(string zone, params string[] args)
    {
        var p = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        p.ArgumentList.Add(typeof(Rig).Assembly.Location);
        foreach (var a in args) p.ArgumentList.Add(a);
        p.Environment["TZ"] = zone; p.Environment.Remove("PGTZ");
        return Process.Start(p)!;
    }

    public async Task StartServer(string name)
    {
        var p = Launch(_process, "worker", With(_session), name, _legacy.ToString(), _sliding.ToString());
        _servers[name] = p; var up = new TaskCompletionSource();
        p.OutputDataReceived += (_, e) => { if (e.Data == null) return; _lines.Enqueue(e.Data); if (e.Data.Contains("] up:")) up.TrySetResult(); };
        p.ErrorDataReceived += (_, e) => { if (e.Data != null) _lines.Enqueue("stderr " + e.Data); };
        p.BeginOutputReadLine(); p.BeginErrorReadLine();
        await up.Task.WaitAsync(TimeSpan.FromSeconds(40));
    }

    public async Task<string> Child(string zone, params string[] args)
    {
        using var p = Launch(zone, args);
        var err = p.StandardError.ReadToEndAsync(); var text = await p.StandardOutput.ReadToEndAsync();
        await p.WaitForExitAsync();
        return (text + await err).Trim();
    }
    public void Check(string line, string expected)
    {
        var ok = line.Contains(expected); if (!ok) Wrong.Add(line);
        _out.WriteLine($"RESULT {(ok ? "as predicted" : "NOT as predicted")} {line}");
    }

    public void Signal(string server, string signal) => Process.Start("kill", $"-{signal} {_servers[server].Id}").WaitForExit();
    public void Mark(string what) { Marked = Now(); _lines.Enqueue($"test: {what}"); }
    static double Now() => (DateTime.UtcNow - DateTime.UnixEpoch).TotalSeconds;
    public Task Watch(int seconds) => Task.Delay(TimeSpan.FromSeconds(seconds));

    public async Task WaitForRuns(int n, int seconds)
    {
        for (var end = Now() + seconds; Now() < end; await Task.Delay(100)) if ((await Runs()).Count >= n) return;
        throw new TimeoutException($"{n} runs not seen: " + string.Join(" | ", _lines));
    }

    public async Task Sql(string sql) { await using var c = new NpgsqlConnection(_cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand(sql, c); await cmd.ExecuteNonQueryAsync(); }
    async Task<object?> Scalar(string sql) { await using var c = new NpgsqlConnection(_cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand(sql, c); return await cmd.ExecuteScalarAsync(); }
    async Task<List<Run>> Runs()
    {
        var list = new List<Run>(); await using var c = new NpgsqlConnection(_cs); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT job_key, server, extract(epoch FROM started)::float8, extract(epoch FROM ended)::float8, outcome FROM executions ORDER BY id", c);
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync()) list.Add(new(r.GetString(0), r.GetString(1), r.GetDouble(2), r.IsDBNull(3) ? null : r.GetDouble(3), r.IsDBNull(4) ? null : r.GetString(4)));
        return list;
    }

    public async Task<Result> Report(string id)
    {
        var runs = await Runs(); var left = Convert.ToInt32(await Scalar("SELECT count(*) FROM hangfire.jobqueue"));
        var state = (string?)await Scalar($"SELECT statename FROM hangfire.job WHERE id = {id}");
        var history = (string?)await Scalar($"SELECT string_agg(name, ',' ORDER BY id) FROM hangfire.state WHERE jobid = {id}");
        var t0 = runs[0].Started; List<(long Id, double At)> f; lock (_fetches) f = _fetches.ToList();
        _out.WriteLine($"RESULT {_name} legacy={_legacy} sliding={_sliding} process={_process} sessionSetting='{_session}': runs={runs.Count} rowsLeft={left} state={state} fetchedatValues={f.Count} keepAliveWarnings={Warnings}" + (Marked > 0 ? $" signalAt={Marked - t0:F1}" : ""));
        foreach (var r in runs) _out.WriteLine($"  run {r.Key} on {r.Server}: {r.Started - t0:F1} s to {(r.Ended - t0)?.ToString("F1") ?? "-"} s {r.Outcome}");
        _out.WriteLine($"  fetchedat (s): {string.Join(" ", f.Select(x => $"{x.Id}@{x.At - t0:F1}"))}");
        _out.WriteLine($"  history: {history}");
        foreach (var l in _lines) _out.WriteLine("  " + l);
        return new(runs, left, state, f.Count);
    }

    public async ValueTask DisposeAsync()
    {
        _stop.Cancel(); try { await _poll; } catch { }
        foreach (var p in _servers.Values) { try { p.Kill(true); } catch { } p.Dispose(); }
        await _pg.DisposeAsync();
    }
}
