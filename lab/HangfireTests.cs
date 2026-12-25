using System.Diagnostics;
using Hangfire;
using Hangfire.PostgreSql;
using Hangfire.Server;
using Testcontainers.PostgreSql;
namespace Lab;

public static class Jobs
{
    public static string Pg = "";
    public static void Hold(string key, int seconds, PerformContext context) => Body(key, seconds, context);
    [DisableConcurrentExecution(300)]
    public static void Locked(string key, int seconds, PerformContext context) => Body(key, seconds, context);
    static void Body(string key, int seconds, PerformContext context)
    {
        var id = Sql.Run(Pg, $"insert into runs(key, server) values ('{key}', '{context.ServerId.Split(':')[0]} job {context.BackgroundJob.Id}') returning id").GetAwaiter().GetResult();
        Thread.Sleep(TimeSpan.FromSeconds(seconds));
        Sql.Run(Pg, $"update runs set ended = clock_timestamp() where id = {id}").GetAwaiter().GetResult();
    }
}

public sealed class HangfireTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
    string Pg => _pg.GetConnectionString();
    public async Task InitializeAsync()
    {
        await _pg.StartAsync(); Jobs.Pg = Pg;
        await Sql.Run(Pg, "create table runs(id bigserial primary key, key text, server text, started timestamptz default clock_timestamp(), ended timestamptz)");
    }
    public Task DisposeAsync() => _pg.DisposeAsync().AsTask();

    PostgreSqlStorage Storage(Action<PostgreSqlStorageOptions> set)
    {
        var o = new PostgreSqlStorageOptions { QueuePollInterval = TimeSpan.FromSeconds(1) }; set(o);
        return new PostgreSqlStorage(new Hangfire.PostgreSql.Factories.NpgsqlConnectionFactory(Pg, o), o);
    }
    static BackgroundJobServer Server(JobStorage s, string name) => new(new BackgroundJobServerOptions { ServerName = name, WorkerCount = 2, SchedulePollingInterval = TimeSpan.FromSeconds(1) }, s);
    async Task<int> Count(string where = "true") => Convert.ToInt32(await Sql.Run(Pg, $"select count(*) from runs where {where}"));
    Task<object?> Overlaps() => Sql.Run(Pg, "select count(*) from runs a join runs b on a.id < b.id and b.started < coalesce(a.ended, now()) and a.started < coalesce(b.ended, now())");
    async Task Dump(string title)
    {
        output.WriteLine($"RESULT {title}: runs {await Count()}, overlapping pairs {await Overlaps()}");
        foreach (var r in await Sql.Rows(Pg, "select id, server, round(extract(epoch from started - (select min(started) from runs)), 1), round(extract(epoch from ended - (select min(started) from runs)), 1) from runs order by id")) output.WriteLine("  run " + r);
    }
    async Task Until(Func<Task<bool>> ok, int seconds) { var sw = Stopwatch.StartNew(); while (!await ok()) { if (sw.Elapsed.TotalSeconds > seconds) throw new TimeoutException(); await Task.Delay(500); } }

    // The published set-up: sliding on, 5 minutes, and a job of 6 min 40 s, with a second idle server.
    [Fact] public async Task Setup_to_copy_long_job_runs_once()
    {
        var s = Storage(o => { o.UseSlidingInvisibilityTimeout = true; o.InvisibilityTimeout = TimeSpan.FromMinutes(5); });
        using (Server(s, "a")) using (Server(s, "b"))
        {
            new BackgroundJobClient(s).Enqueue(() => Jobs.Hold("long", 400, null!));
            await Until(async () => await Count("ended is not null") >= 1, 480);
            await Task.Delay(20_000);
            await Dump("setup_to_copy");
        }
        Assert.Equal(1, await Count());
    }

    // Is it the SERVER THAT FETCHES whose timeout decides? Old server: sliding off, 30 min. New server: sliding on, 5 s.
    [Fact] public async Task New_server_takes_a_job_an_old_server_still_runs()
    {
        var old = Storage(o => { });
        var neu = Storage(o => { o.UseSlidingInvisibilityTimeout = true; o.InvisibilityTimeout = TimeSpan.FromSeconds(5); });
        using (Server(old, "old"))
        {
            new BackgroundJobClient(old).Enqueue(() => Jobs.Hold("deploy", 30, null!));
            await Until(async () => await Count() >= 1, 60);
            using (Server(neu, "new")) { await Task.Delay(35_000); await Dump("new_server_shorter_timeout"); await Task.Delay(8_000); }
        }
    }

    // Two jobs of one method with [DisableConcurrentExecution], each 30 s.
    [Theory] [InlineData(10)] [InlineData(120)]
    public async Task DisableConcurrentExecution(int lockTimeout)
    {
        var s = Storage(o => { o.UseSlidingInvisibilityTimeout = true; o.DistributedLockTimeout = TimeSpan.FromSeconds(lockTimeout); });
        using (Server(s, "a")) using (Server(s, "b"))
        {
            var c = new BackgroundJobClient(s);
            c.Enqueue(() => Jobs.Locked("x", 30, null!)); c.Enqueue(() => Jobs.Locked("x", 30, null!));
            await Until(async () => await Count("ended is not null") >= 2, 200);
            await Task.Delay(3000);
            await Dump($"disable_concurrent lock timeout {lockTimeout} s, job 30 s");
        }
    }

    // One job of 20 s, sliding off, invisibility 5 s, lock timeout above the job: is there a second run after the first?
    [Fact] public async Task DisableConcurrentExecution_and_a_refetched_job()
    {
        var s = Storage(o => { o.InvisibilityTimeout = TimeSpan.FromSeconds(5); o.DistributedLockTimeout = TimeSpan.FromSeconds(120); });
        using (Server(s, "a")) using (Server(s, "b"))
        {
            new BackgroundJobClient(s).Enqueue(() => Jobs.Locked("x", 20, null!));
            await Task.Delay(70_000);
            await Dump("disable_concurrent, one job refetched");
        }
    }
}
