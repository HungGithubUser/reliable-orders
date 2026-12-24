using System.Globalization;
using Hangfire;
using Hangfire.Logging;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;
using Hangfire.Server;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Lab;

// Child processes. The Npgsql switch and the process time zone (TZ) are process-wide, so each server is its own process.
//   worker <connection> <name> <legacy> <sliding>      a Hangfire server with one worker, until killed or SIGTERM
//   probe  <connection> <iso instant>                  RemoveFromQueue on a row with that fetchedat (legacy on)
//   lock   <connection X> <connection Y>               is a held lock given away? (legacy on)
public static class Program
{
    public static async Task<int> Main(string[] a)
    {
        if (a.Length == 0) return 0;
        var legacy = a[0] != "worker" || bool.Parse(a[3]);
        if (legacy) AppContext.SetSwitch("Npgsql.EnableLegacyTimestampBehavior", true); // before any use of Npgsql
        if (a[0] == "worker") return await Worker(a[1], a[2], legacy, bool.Parse(a[4]));
        if (a[0] == "probe") return Probe(a[1], a[2]);
        if (a[0] == "lock") return Lock(a[1], a[2]);
        return 2;
    }

    static async Task<int> Worker(string pg, string name, bool legacy, bool sliding)
    {
        Jobs.ConnectionString = pg;
        LogProvider.SetCurrentLogProvider(new ConsoleLog(name));
        var storage = Jobs.Storage(pg, sliding);
        var b = Host.CreateApplicationBuilder();
        b.Logging.ClearProviders();
        b.Services.AddHangfire(c => c.UseLogProvider(new ConsoleLog(name)).UseSimpleAssemblyNameTypeSerializer().UseRecommendedSerializerSettings().UseStorage(storage));
        b.Services.AddHangfireServer((_, o) => { o.ServerName = name; o.WorkerCount = 1; o.SchedulePollingInterval = TimeSpan.FromSeconds(1); }, storage);
        using var host = b.Build();
        await host.StartAsync();
        Console.WriteLine($"[{name}] up: Hangfire.PostgreSql {typeof(PostgreSqlStorage).Assembly.GetName().Version}, Npgsql {typeof(NpgsqlConnection).Assembly.GetName().Version}, legacy={legacy}, sliding={sliding}, process zone={TimeZoneInfo.Local.Id} ({TimeZoneInfo.Local.GetUtcOffset(DateTime.UtcNow)}), session zone={Scalar(pg, "SHOW timezone")}");
        await host.WaitForShutdownAsync();
        Console.WriteLine($"[{name}] stopped");
        return 0;
    }

    static object? Scalar(string pg, string sql)
    {
        using var c = new NpgsqlConnection(pg); c.Open();
        using var cmd = new NpgsqlCommand(sql, c);
        return cmd.ExecuteScalar();
    }

    static int Probe(string pg, string instant)
    {
        var storage = Jobs.Storage(pg, false);
        using var c = new NpgsqlConnection(pg); c.Open();
        using var ins = new NpgsqlCommand($"INSERT INTO hangfire.jobqueue (jobid, queue, fetchedat) VALUES (1, 'probe', '{instant}'::timestamptz) RETURNING id", c);
        var id = Convert.ToInt64(ins.ExecuteScalar());
        using var sel = new NpgsqlCommand($"SELECT fetchedat FROM hangfire.jobqueue WHERE id = {id}", c);
        var read = (DateTime)sel.ExecuteScalar()!;
        new PostgreSqlFetchedJob(storage, id, "1", "probe", read).RemoveFromQueue();
        using var cnt = new NpgsqlCommand($"SELECT count(*) FROM hangfire.jobqueue WHERE id = {id}", c);
        var deleted = (long)cnt.ExecuteScalar()! == 0;
        Console.WriteLine($"PROBE process={TimeZoneInfo.Local.Id} session={Scalar(pg, "SHOW timezone")} instant={instant} read={read.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} kind={read.Kind} deleted={deleted}");
        return 0;
    }

    static int Lock(string x, string y)
    {
        var first = Jobs.Storage(x, false); var second = Jobs.Storage(y, false);
        using var cx = first.GetConnection(); using var cy = second.GetConnection();
        cx.AcquireDistributedLock("probe", TimeSpan.FromSeconds(2)); // held until the process ends
        bool got;
        try { cy.AcquireDistributedLock("probe", TimeSpan.FromSeconds(2)); got = true; }
        catch (PostgreSqlDistributedLockException) { got = false; }
        Console.WriteLine($"LOCK holder session={Scalar(x, "SHOW timezone")} second session={Scalar(y, "SHOW timezone")} secondGotIt={got}");
        Environment.Exit(0);
        return 0;
    }
}

sealed class ConsoleLog(string name) : ILogProvider, ILog
{
    public ILog GetLogger(string n) => this;
    public bool Log(Hangfire.Logging.LogLevel level, Func<string>? message, Exception? ex = null)
    {
        if (level < Hangfire.Logging.LogLevel.Warn) return false;
        if (message != null) Console.WriteLine($"[{name}] {level}: {message().Split('\n')[0]} {ex?.GetType().Name}");
        return true;
    }
}

public static class Jobs
{
    public static string ConnectionString = "";
    public const int TimeoutSeconds = 10;

    public static PostgreSqlStorage Storage(string pg, bool sliding)
    {
        var o = new PostgreSqlStorageOptions
        {
            QueuePollInterval = TimeSpan.FromSeconds(1),
            InvisibilityTimeout = TimeSpan.FromSeconds(TimeoutSeconds),
            UseSlidingInvisibilityTimeout = sliding,
        };
        return new PostgreSqlStorage(new NpgsqlConnectionFactory(pg, o), o);
    }

    static async Task<(long Id, long Number)> Start(string key, PerformContext x)
    {
        await using var c = new NpgsqlConnection(ConnectionString); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("INSERT INTO executions (job_key, server, started) VALUES (@k, @s, clock_timestamp()) RETURNING id, (SELECT count(*) + 1 FROM executions WHERE job_key = @k)", c);
        cmd.Parameters.AddWithValue("k", key); cmd.Parameters.AddWithValue("s", x.ServerId.Split(':')[0]);
        await using var r = await cmd.ExecuteReaderAsync(); await r.ReadAsync();
        return (r.GetInt64(0), r.GetInt64(1));
    }
    static async Task End(long id, string outcome)
    {
        await using var c = new NpgsqlConnection(ConnectionString); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("UPDATE executions SET ended = clock_timestamp(), outcome = @o WHERE id = @i", c);
        cmd.Parameters.AddWithValue("o", outcome); cmd.Parameters.AddWithValue("i", id);
        await cmd.ExecuteNonQueryAsync();
    }

    public static async Task Hold(string key, int first, int later, bool honour, PerformContext x, CancellationToken token)
    {
        var (id, n) = await Start(key, x);
        try { await Task.Delay(TimeSpan.FromSeconds(n == 1 ? first : later), honour ? token : CancellationToken.None); }
        catch (OperationCanceledException) { await End(id, "cancelled"); throw; }
        await End(id, "completed");
    }

    [AutomaticRetry(Attempts = 1, DelaysInSeconds = new[] { 40 })]
    public static async Task ThrowsOnce(string key, PerformContext x)
    {
        var (id, n) = await Start(key, x);
        await End(id, n == 1 ? "threw" : "completed");
        if (n == 1) throw new InvalidOperationException("first run fails");
    }
}
