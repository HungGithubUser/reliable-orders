using System.Collections.Concurrent;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;
using Hangfire.Server;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Hangfire.Tests;

// One row per execution of a job, written by the job itself as its first statement. That insert is the "side effect":
// think of it as the e-mail that was sent or the payment that was captured. A row is never deleted, so a process
// that is killed leaves its row behind.
public sealed record Execution(long Id, string JobKey, string Server, int Number, DateTime StartedAt, DateTime? EndedAt,
    DateTime? TokenCancelledAt, string? Outcome);

public static class Effects
{
    // Set by Jobs.BuildHost, in the test process and in the child process. The tests in this assembly run one at a time.
    public static string ConnectionString = "";

    public static async Task CreateTableAsync(string pg)
    {
        await using var c = new NpgsqlConnection(pg);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("""
            CREATE TABLE IF NOT EXISTS executions (
              id bigserial PRIMARY KEY, job_key text NOT NULL, server text NOT NULL, number int NOT NULL,
              started_at timestamptz NOT NULL, ended_at timestamptz, token_cancelled_at timestamptz, outcome text)
            """, c);
        await cmd.ExecuteNonQueryAsync();
    }

    // Inserts the row and returns (id, execution number for this key). The advisory lock numbers executions of one key.
    public static async Task<(long Id, int Number)> StartAsync(string key, string server)
    {
        await using var c = new NpgsqlConnection(ConnectionString);
        await c.OpenAsync();
        await using var tx = await c.BeginTransactionAsync();
        await using (var l = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtext(@k))", c, tx))
        {
            l.Parameters.AddWithValue("k", key);
            await l.ExecuteNonQueryAsync();
        }
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO executions (job_key, server, number, started_at)
            VALUES (@k, @s, (SELECT count(*) + 1 FROM executions WHERE job_key = @k), @t)
            RETURNING id, number
            """, c, tx);
        cmd.Parameters.AddWithValue("k", key);
        cmd.Parameters.AddWithValue("s", server);
        cmd.Parameters.AddWithValue("t", DateTime.UtcNow);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        var result = (r.GetInt64(0), r.GetInt32(1));
        await r.CloseAsync();
        await tx.CommitAsync();
        return result;
    }

    public static async Task EndAsync(long id, string outcome, DateTime? tokenCancelledAt)
    {
        await using var c = new NpgsqlConnection(ConnectionString);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "UPDATE executions SET ended_at = @t, outcome = @o, token_cancelled_at = @c WHERE id = @id", c);
        cmd.Parameters.AddWithValue("t", DateTime.UtcNow);
        cmd.Parameters.AddWithValue("o", outcome);
        cmd.Parameters.AddWithValue("c", (object?)tokenCancelledAt ?? DBNull.Value);
        cmd.Parameters.AddWithValue("id", id);
        await cmd.ExecuteNonQueryAsync();
    }

    public static async Task<List<Execution>> ForAsync(string pg, string key)
    {
        await using var c = new NpgsqlConnection(pg);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand("""
            SELECT id, job_key, server, number, started_at, ended_at, token_cancelled_at, outcome
            FROM executions WHERE job_key = @k ORDER BY number
            """, c);
        cmd.Parameters.AddWithValue("k", key);
        var list = new List<Execution>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
            list.Add(new Execution(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetInt32(3),
                r.GetFieldValue<DateTime>(4), r.IsDBNull(5) ? null : r.GetFieldValue<DateTime>(5),
                r.IsDBNull(6) ? null : r.GetFieldValue<DateTime>(6), r.IsDBNull(7) ? null : r.GetString(7)));
        return list;
    }

    // The job's row in Hangfire.PostgreSql's queue table: (exists, fetchedat is null).
    public static async Task<string> QueueRowAsync(string pg, string schema, string jobId)
    {
        await using var c = new NpgsqlConnection(pg);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand($"SELECT fetchedat FROM \"{schema}\".jobqueue WHERE jobid = @id", c);
        cmd.Parameters.AddWithValue("id", long.Parse(jobId));
        await using var r = await cmd.ExecuteReaderAsync();
        if (!await r.ReadAsync()) return "no row";
        return r.IsDBNull(0) ? "row, fetchedat NULL (visible)" : "row, fetchedat set (invisible)";
    }
}

public static class Jobs
{
    static string ServerName(PerformContext context) => context.ServerId.Split(':')[0];

    // Writes its side effect, then holds for firstHoldSeconds on its first execution and laterHoldSeconds on later
    // ones. honourToken: await the delay with the CancellationToken Hangfire passes in, or ignore the token.
    public static async Task Hold(string key, int firstHoldSeconds, int laterHoldSeconds, bool honourToken,
        PerformContext context, CancellationToken token)
    {
        var (id, number) = await Effects.StartAsync(key, ServerName(context));
        DateTime? cancelledAt = null;
        using var registration = token.Register(() => cancelledAt = DateTime.UtcNow);
        var hold = TimeSpan.FromSeconds(number == 1 ? firstHoldSeconds : laterHoldSeconds);
        try
        {
            if (honourToken) await Task.Delay(hold, token);
            else await Task.Delay(hold);
        }
        catch (OperationCanceledException)
        {
            await Effects.EndAsync(id, "cancelled", cancelledAt);
            throw;
        }
        await Effects.EndAsync(id, "completed", cancelledAt);
    }

    // Writes its side effect and throws. Retried by an explicit AutomaticRetry with a short schedule.
    [AutomaticRetry(Attempts = 3, DelaysInSeconds = new[] { 2, 4, 6 })]
    public static async Task FailsWithShortRetries(string key, PerformContext context)
    {
        var (id, number) = await Effects.StartAsync(key, ServerName(context));
        await Effects.EndAsync(id, "threw", null);
        throw new InvalidOperationException($"execution {number} failed");
    }

    // The same, with no attribute: the global AutomaticRetryAttribute (GlobalJobFilters) applies.
    public static async Task FailsWithDefaultRetries(string key, PerformContext context)
    {
        var (id, number) = await Effects.StartAsync(key, ServerName(context));
        await Effects.EndAsync(id, "threw", null);
        throw new InvalidOperationException($"execution {number} failed");
    }

    // Hangfire's log provider is global (LibLog). Hangfire.NetCore points it at the host's ILoggerFactory, which is disposed
    // with the host, so every host here uses one logger factory that lives as long as the process.
    public static readonly HangfireLog Log = new();
    static readonly ILoggerFactory LoggerFactory = Microsoft.Extensions.Logging.LoggerFactory.Create(b => b.AddProvider(Log));
    static readonly Hangfire.Logging.ILogProvider LogProvider = new Hangfire.AspNetCore.AspNetCoreLogProvider(LoggerFactory);

    public static PostgreSqlStorage Storage(string pg, string schema, TimeSpan invisibilityTimeout, bool sliding)
    {
        GlobalConfiguration.Configuration.UseLogProvider(LogProvider);
        var options = new PostgreSqlStorageOptions
        {
            SchemaName = schema,
            QueuePollInterval = TimeSpan.FromSeconds(1),   // default 15 s
            InvisibilityTimeout = invisibilityTimeout,      // default 30 min
            UseSlidingInvisibilityTimeout = sliding,        // default false
            PrepareSchemaIfNecessary = true,
        };
        return new PostgreSqlStorage(new NpgsqlConnectionFactory(pg, options), options);
    }

    // A generic host with one Hangfire server (BackgroundJobServerHostedService from Hangfire.NetCore) and one worker.
    public static IHost BuildHost(string pg, PostgreSqlStorage storage, string serverName)
    {
        Effects.ConnectionString = pg;
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddHangfire(c => c
            .UseLogProvider(LogProvider)
            .UseSimpleAssemblyNameTypeSerializer()
            .UseRecommendedSerializerSettings()
            .UseStorage(storage));
        builder.Services.AddHangfireServer((_, o) =>
        {
            o.ServerName = serverName;
            o.WorkerCount = 1;
            o.SchedulePollingInterval = TimeSpan.FromSeconds(1);  // default 15 s
        }, storage);
        return builder.Build();
    }

    public static string Short(string s) { s = s.Split('\n')[0].Trim(); return s.Length > 140 ? s[..140] + "..." : s; }
}

// Collects Hangfire's own warnings and errors (Hangfire.NetCore routes them through Microsoft.Extensions.Logging).
public sealed class HangfireLog : ILoggerProvider
{
    public readonly ConcurrentQueue<string> Lines = new();
    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);
    public void Dispose() { }

    sealed class Logger(HangfireLog owner, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel is >= LogLevel.Warning and < LogLevel.None;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel) || !category.StartsWith("Hangfire")) return;
            owner.Lines.Enqueue($"{logLevel} {category.Split('.').Last()}: {Jobs.Short(formatter(state, exception))}");
        }
    }
}
