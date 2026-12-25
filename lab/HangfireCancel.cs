using System.Diagnostics;
using Hangfire;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

public static class Steps
{
    public static string Connection = "";
    public const int All = 10;

    // Ten steps of half a second. Catches the cancellation, logs and returns.
    [AutomaticRetry(Attempts = 0)]
    public static async Task Catching(string key, CancellationToken token)
    {
        try { await Work(key, token); }
        catch (OperationCanceledException) { await Sql($"insert into done values ('{key}', 'cancelled')"); }
    }

    // The same work. The exception leaves the job.
    [AutomaticRetry(Attempts = 0)]
    public static Task Throwing(string key, CancellationToken token) => Work(key, token);

    static async Task Work(string key, CancellationToken token)
    {
        await Sql($"insert into done values ('{key}', 'start')");
        for (var i = 0; i < All; i++) { await Task.Delay(500, token); await Sql($"insert into done values ('{key}', 'step')"); }
        await Sql($"insert into done values ('{key}', 'finished')");
    }

    public static async Task<object?> Sql(string sql)
    {
        await using var c = new NpgsqlConnection(Connection);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        return await cmd.ExecuteScalarAsync();
    }
}

public class HangfireCancel(ITestOutputHelper output)
{
    [Fact]
    public async Task Catch_and_return_or_let_it_go()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await pg.StartAsync();
        Steps.Connection = pg.GetConnectionString();
        await Steps.Sql("create table done (key text, what text)");
        for (var run = 1; run <= 3; run++)
        {
            foreach (var catching in new[] { true, false })
            {
                var key = (catching ? "catching" : "throwing") + run;
                var storage = Storage();
                string id;
                double stop;
                using (var first = Server(storage))
                {
                    await first.StartAsync();
                    var client = new BackgroundJobClient(storage);
                    id = catching ? client.Enqueue(() => Steps.Catching(key, CancellationToken.None)) : client.Enqueue(() => Steps.Throwing(key, CancellationToken.None));
                    await Until(async () => await Count(key, "step") >= 2);
                    var clock = Stopwatch.StartNew();
                    await first.StopAsync();                       // a normal shutdown, as in a deploy
                    stop = clock.Elapsed.TotalSeconds;
                }
                var state = await State(id); var queued = await Queued(id); var steps = await Count(key, "step");
                output.WriteLine($"{key} = after the shutdown ({stop:F1} s): state {state}, rows in the queue {queued}, steps {steps} of 10, finished {await Count(key, "finished")}");

                using (var second = Server(Storage()))             // the next version starts
                {
                    await second.StartAsync();
                    if (catching) await Task.Delay(TimeSpan.FromSeconds(20)); else await Until(async () => await State(id) == "Succeeded");
                    await second.StopAsync();
                }
                var history = await Steps.Sql($"select string_agg(name, ' > ' order by id) from hangfire.state where jobid = {id}");
                output.WriteLine($"{key} = after 20 s or more of the next server: state {await State(id)}, starts {await Count(key, "start")}, finished {await Count(key, "finished")}, history {history}");

                Assert.InRange(steps, 2, 9);
                Assert.Equal(catching ? "Succeeded" : "Processing", state);
                Assert.Equal(catching ? 0 : 1, queued);
                Assert.Equal(catching ? 1 : 2, await Count(key, "start"));
                Assert.Equal(catching ? 0 : 1, await Count(key, "finished"));
                Assert.Equal("Succeeded", await State(id));
            }
        }
    }

    static async Task<long> Count(string key, string what) => (long)(await Steps.Sql($"select count(*) from done where key = '{key}' and what = '{what}'"))!;
    static async Task<string> State(string id) => (string)(await Steps.Sql($"select coalesce(statename, 'none') from hangfire.job where id = {id}"))!;
    static async Task<long> Queued(string id) => (long)(await Steps.Sql($"select count(*) from hangfire.jobqueue where jobid = {id}"))!;

    static async Task Until(Func<Task<bool>> done)
    {
        for (var i = 0; i < 600; i++) { if (await done()) return; await Task.Delay(100); }
        throw new TimeoutException("waited 60 s");
    }

    static readonly ILoggerFactory Logs = LoggerFactory.Create(_ => { });

    static PostgreSqlStorage Storage()
    {
        var options = new PostgreSqlStorageOptions { UseSlidingInvisibilityTimeout = true, QueuePollInterval = TimeSpan.FromSeconds(1) };
        return new PostgreSqlStorage(new NpgsqlConnectionFactory(Steps.Connection, options), options);
    }

    static IHost Server(PostgreSqlStorage storage)
    {
        var provider = new Hangfire.AspNetCore.AspNetCoreLogProvider(Logs);   // Hangfire's log provider is static: it must outlive the host
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddHangfire(c => c.UseLogProvider(provider).UseSimpleAssemblyNameTypeSerializer().UseRecommendedSerializerSettings().UseStorage(storage));
        builder.Services.AddHangfireServer((_, o) => o.WorkerCount = 1, storage);
        return builder.Build();
    }
}
