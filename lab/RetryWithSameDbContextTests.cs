using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit.Abstractions;

namespace PgClaims.Tests;

// An idempotent handler (message id and change in one transaction) inside a retry loop of our own, without
// EnableRetryOnFailure. The first attempt fails for real: a deadlock at SaveChangesAsync, or a connection that the
// server ends after SaveChangesAsync and before CommitAsync. What does the second attempt write when it gets the
// same DbContext, and what when it gets a new one?
[Collection(nameof(Postgres))]
public sealed class RetryWithSameDbContextTests(Postgres postgres, ITestOutputHelper output)
{
    const string ConsumerName = "payments";

    public sealed class Account { public int Id { get; set; } public int Balance { get; set; } }
    public sealed class Order { public int Id { get; set; } public string Status { get; set; } = ""; }

    sealed class ShopDb(string cs) : DbContext
    {
        public DbSet<Account> Accounts => Set<Account>();
        public DbSet<Order> Orders => Set<Order>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) => b.UseNpgsql(cs);
        protected override void OnModelCreating(ModelBuilder b)
        {
            b.Entity<Account>(e => { e.ToTable("accounts"); e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever(); e.Property(x => x.Balance).HasColumnName("balance"); });
            b.Entity<Order>(e => { e.ToTable("orders"); e.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever(); e.Property(x => x.Status).HasColumnName("status"); });
        }
    }

    public static TheoryData<bool, int> Cases()
    {
        var data = new TheoryData<bool, int>();
        foreach (var same in new[] { true, false })
            for (var run = 1; run <= 5; run++) data.Add(same, run);
        return data;
    }

    [Theory, MemberData(nameof(Cases))]
    public async Task Deadlock_at_SaveChanges(bool sameDbContext, int run)
    {
        var cs = await PrepareAsync();
        await using var control = await Sql.Open(cs);

        // The rival locks account 2 now, and asks for account 1 once the handler holds that one and waits for account 2.
        await using var rival = await Sql.Open(cs);
        await Sql.Execute(rival, "set deadlock_timeout = '60s'");     // so the handler, not the rival, finds the deadlock
        await Sql.Execute(rival, "begin");
        await Sql.Execute(rival, "select 1 from accounts where id = 2 for update");
        var rivalDone = Task.Run(async () =>
        {
            await Sql.WaitUntil(control, "select exists (select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock')", "the handler never waited");
            await Sql.Execute(rival, "select 1 from accounts where id = 1 for update");
            await Sql.Execute(rival, "commit");
        });

        var log = await RunAsync(cs, sameDbContext, async db =>
        {
            var from = await db.Accounts.SingleAsync(a => a.Id == 1);
            var to = await db.Accounts.SingleAsync(a => a.Id == 2);
            var loaded = from.Balance;
            from.Balance -= 30;
            to.Balance += 30;
            return $"loaded {loaded}, set {from.Balance}";
        }, beforeCommit: null);
        await rivalDone;

        var (balance, _, ids) = await ReadAsync(control);
        Report("deadlock", sameDbContext, run, log, $"balance {balance}, ids saved {ids}");
        Assert.Equal((2, "40P01", "SaveChanges"), (log.Attempts, log.SqlState, log.FailedAt));
        Assert.Equal(1, ids);
        Assert.Equal(sameDbContext ? 40 : 70, balance);
    }

    [Theory, MemberData(nameof(Cases))]
    public async Task Commit_fails_after_SaveChanges_and_the_handler_sets_a_status(bool sameDbContext, int run)
    {
        var cs = await PrepareAsync();
        await using var control = await Sql.Open(cs);
        var log = await RunAsync(cs, sameDbContext, async db =>
        {
            var order = await db.Orders.SingleAsync(o => o.Id == 1);
            var loaded = order.Status;
            order.Status = "Paid";
            return $"loaded {loaded}, set Paid";
        }, beforeCommit: db => EndConnectionAsync(control, db));

        var (_, status, ids) = await ReadAsync(control);
        Report("commit/status", sameDbContext, run, log, $"status {status}, ids saved {ids}");
        Assert.Equal((2, "Commit"), (log.Attempts, log.FailedAt));
        Assert.Equal(1, ids);
        Assert.Equal(sameDbContext ? "Pending" : "Paid", status);
    }

    [Theory, MemberData(nameof(Cases))]
    public async Task Commit_fails_after_SaveChanges_and_the_handler_subtracts(bool sameDbContext, int run)
    {
        var cs = await PrepareAsync();
        await using var control = await Sql.Open(cs);
        var log = await RunAsync(cs, sameDbContext, async db =>
        {
            var from = await db.Accounts.SingleAsync(a => a.Id == 1);
            var loaded = from.Balance;
            from.Balance -= 30;
            return $"loaded {loaded}, set {from.Balance}";
        }, beforeCommit: db => EndConnectionAsync(control, db));

        var (balance, _, ids) = await ReadAsync(control);
        Report("commit/subtract", sameDbContext, run, log, $"balance {balance}, ids saved {ids}");
        Assert.Equal((2, "Commit"), (log.Attempts, log.FailedAt));
        Assert.Equal(1, ids);
        Assert.Equal(sameDbContext ? 40 : 70, balance);
    }

    // --- the handler and the loop ---------------------------------------------------------------

    sealed class Log { public int Attempts; public string SqlState = "", FailedAt = "", Step = ""; public List<string> Lines = []; }

    static async Task<Log> RunAsync(string cs, bool sameDbContext, Func<Tables, Task<string>> change, Func<DbContext, Task>? beforeCommit)
    {
        var log = new Log();
        var messageId = Guid.NewGuid();
        // The handler's sessions look for a deadlock after 3 seconds (the default is 1), so a slow machine cannot miss it.
        var handlerCs = new NpgsqlConnectionStringBuilder(cs) { Options = "-c deadlock_timeout=3s" }.ConnectionString;
        var shared = sameDbContext ? new ShopDb(handlerCs) : null;
        try
        {
            while (true)
            {
                log.Attempts++;
                var db = shared ?? new ShopDb(handlerCs);
                try
                {
                    var applied = await HandleAsync(db, messageId, change, log.Attempts == 1 ? beforeCommit : null, log);
                    log.Lines.Add($"attempt {log.Attempts}: applied {applied}");
                    return log;
                }
                catch (Exception ex) when (IsTransient(ex) && log.Attempts < 5)
                {
                    var pg = Find<PostgresException>(ex);
                    log.FailedAt = log.Step;
                    log.SqlState = pg?.SqlState ?? "";
                    log.Lines.Add($"attempt {log.Attempts}: failed at {log.Step}: {ex.GetType().Name} / SqlState {pg?.SqlState ?? "none"} / {(pg?.MessageText ?? ex.GetBaseException().Message)}");
                    await Task.Delay(400);
                }
                finally { if (shared is null) await db.DisposeAsync(); }
            }
        }
        finally { if (shared is not null) await shared.DisposeAsync(); }
    }

    static async Task<bool> HandleAsync(ShopDb db, Guid messageId, Func<Tables, Task<string>> change, Func<DbContext, Task>? beforeCommit, Log log)
    {
        log.Step = "Begin";
        await using var tx = await db.Database.BeginTransactionAsync();

        log.Step = "Claim";
        var claimed = await db.Database.ExecuteSqlAsync(
            $"insert into processed_messages (consumer, message_id) values ({ConsumerName}, {messageId}) on conflict do nothing");
        if (claimed == 0) return false;   // already processed

        log.Step = "Change";
        var what = await change(new Tables(db.Accounts, db.Orders));
        log.Step = "SaveChanges";
        log.Lines.Add($"attempt {log.Attempts}: {what}");
        var rows = await db.SaveChangesAsync();
        log.Lines.Add($"attempt {log.Attempts}: SaveChanges wrote {rows} row(s)");
        if (beforeCommit is not null) await beforeCommit(db);
        log.Step = "Commit";
        await tx.CommitAsync();
        return true;
    }

    public sealed record Tables(DbSet<Account> Accounts, DbSet<Order> Orders);

    static bool IsTransient(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } => true,
        TimeoutException => true,
        _ => ex.InnerException is { } inner && IsTransient(inner),
    };

    static T? Find<T>(Exception? ex) where T : Exception
    {
        for (; ex is not null; ex = ex.InnerException) if (ex is T t) return t;
        return null;
    }

    // --- helpers --------------------------------------------------------------------------------

    /// <summary>The server ends the handler's session, as in a restart or a failover: its open transaction is rolled back.</summary>
    static async Task EndConnectionAsync(NpgsqlConnection control, DbContext db)
    {
        var pid = ((NpgsqlConnection)db.Database.GetDbConnection()).ProcessID;
        Assert.True(await Sql.Scalar<bool>(control, $"select pg_terminate_backend({pid})"));
        await Sql.WaitUntil(control, $"select not exists (select 1 from pg_stat_activity where pid = {pid})", "the session did not end");
    }

    async Task<string> PrepareAsync()
    {
        var cs = await postgres.NewDatabaseAsync();
        await using var conn = await Sql.Open(cs);
        await Sql.Execute(conn, """
            create table processed_messages (
                consumer     text not null,
                message_id   uuid not null,
                processed_at timestamptz not null default now(),
                primary key (consumer, message_id)
            );
            create table accounts (id int primary key, balance int not null);
            create table orders (id int primary key, status text not null);
            insert into accounts values (1, 100), (2, 0);
            insert into orders values (1, 'Pending');
            """);
        return cs;
    }

    static async Task<(int Balance, string Status, long Ids)> ReadAsync(NpgsqlConnection c) => (
        await Sql.Scalar<int>(c, "select balance from accounts where id = 1"),
        await Sql.Scalar<string>(c, "select status from orders where id = 1"),
        await Sql.Scalar<long>(c, "select count(*) from processed_messages"));

    void Report(string name, bool same, int run, Log log, string result)
    {
        var context = same ? "same DbContext" : "new DbContext";
        foreach (var line in log.Lines) output.WriteLine($"  {line}");
        output.WriteLine($"RESULT | {name} | {context} | run {run} | attempts {log.Attempts} | failed at {log.FailedAt} {log.SqlState} | {result}");
    }

    [Fact]
    public async Task Versions()
    {
        await using var conn = await Sql.Open(await postgres.NewDatabaseAsync());
        output.WriteLine($"VERSIONS | {await Sql.Scalar<string>(conn, "select version()")} | EF Core {Version(typeof(DbContext))} | provider {Version(typeof(NpgsqlDbContextOptionsBuilderExtensions))} | Npgsql {Version(typeof(NpgsqlConnection))} | wal_level {await Sql.Scalar<string>(conn, "show wal_level")}");
        static string Version(Type t) => System.Diagnostics.FileVersionInfo.GetVersionInfo(t.Assembly.Location).ProductVersion!.Split('+')[0];
    }
}
