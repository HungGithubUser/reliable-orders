using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// Npgsql through PgBouncer in transaction pooling mode (pool_mode=transaction). What breaks, measured.
// One PostgreSQL 17 container and two PgBouncer containers on one Docker network: one with max_prepared_statements=0
// (prepared statement support off) and one with max_prepared_statements=200. Each scenario uses its own database alias
// in PgBouncer, so it gets its own server pool of 1 or 2 connections and starts clean. Every command also selects
// pg_backend_pid(), so the output shows which server connection ran it. Each "instance" is its own NpgsqlDataSource,
// standing in for a separate app instance or a separate client.
public sealed class PgBouncerFixture : IAsyncLifetime
{
    public const string Image = "edoburu/pgbouncer:v1.26.1-p1";
    public static readonly string[] Pool1 = ["lock_p1", "set_p1", "setlocal_p1", "options_p1", "reset_p1", "noreset_p1", "prep_p1", "listen_p1"];
    public static readonly string[] Pool2 = ["lock_p2", "prepw_p2", "auto_p2", "xact_p2"];

    public readonly INetwork Network = new NetworkBuilder().Build();
    public readonly PostgreSqlContainer Postgres;
    public readonly IContainer BouncerOff;   // max_prepared_statements=0
    public readonly IContainer BouncerOn;    // max_prepared_statements=200

    public PgBouncerFixture()
    {
        Postgres = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(Network).WithNetworkAliases("pg").Build();
        BouncerOff = Bouncer(0);
        BouncerOn = Bouncer(200);
    }

    IContainer Bouncer(int maxPrepared)
    {
        var dbs = string.Join("\n", Pool1.Select(d => $"{d} = host=pg port=5432 dbname=postgres pool_size=1")
            .Concat(Pool2.Select(d => $"{d} = host=pg port=5432 dbname=postgres pool_size=2")));
        var ini = $"""
            [databases]
            {dbs}
            [pgbouncer]
            listen_addr = 0.0.0.0
            listen_port = 6432
            auth_type = scram-sha-256
            auth_file = /tmp/userlist.txt
            admin_users = postgres
            pool_mode = transaction
            max_prepared_statements = {maxPrepared}
            ignore_startup_parameters = extra_float_digits
            """;
        return new ContainerBuilder()
            .WithImage(Image)
            .WithNetwork(Network)
            .WithResourceMapping(Encoding.UTF8.GetBytes(ini), "/tmp/pgbouncer.ini")
            .WithResourceMapping(Encoding.UTF8.GetBytes("\"postgres\" \"postgres\"\n"), "/tmp/userlist.txt")
            .WithEntrypoint("/usr/bin/pgbouncer")
            .WithCommand("/tmp/pgbouncer.ini")
            .WithPortBinding(6432, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("process up"))
            .Build();
    }

    public async Task InitializeAsync()
    {
        await Network.CreateAsync();
        await Postgres.StartAsync();
        await Task.WhenAll(BouncerOff.StartAsync(), BouncerOn.StartAsync());
    }

    public async Task DisposeAsync()
    {
        await BouncerOff.DisposeAsync();
        await BouncerOn.DisposeAsync();
        await Postgres.DisposeAsync();
        await Network.DisposeAsync();
    }
}

public sealed class PgBouncerTransactionModeTests(PgBouncerFixture fx, ITestOutputHelper output) : IClassFixture<PgBouncerFixture>
{
    void Log(string s) => output.WriteLine(s);

    NpgsqlDataSource Instance(IContainer bouncer, string db, bool noResetOnClose = true, string extra = "") =>
        NpgsqlDataSource.Create($"Host={bouncer.Hostname};Port={bouncer.GetMappedPublicPort(6432)};Database={db};" +
            $"Username=postgres;Password=postgres;No Reset On Close={noResetOnClose};Timeout=5;Command Timeout=10;{extra}");

    string Direct => fx.Postgres.GetConnectionString();

    static async Task<(T Value, int Pid)> Q<T>(NpgsqlConnection c, string sql)
    {
        await using var cmd = new NpgsqlCommand($"SELECT {sql}, pg_backend_pid()", c);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return (r.GetFieldValue<T>(0), r.GetInt32(1));
    }

    static async Task Exec(NpgsqlConnection c, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    // Who holds advisory lock `key`, seen from a direct connection to PostgreSQL (not through PgBouncer).
    async Task<string> LockHolders(long key)
    {
        await using var c = new NpgsqlConnection(Direct);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT coalesce(string_agg(pid::text, ','), 'none') FROM pg_locks WHERE locktype = 'advisory' AND objid = @k AND granted", c);
        cmd.Parameters.AddWithValue("k", key);
        return (string)(await cmd.ExecuteScalarAsync())!;
    }

    async Task<bool> DirectTryLock(long key)
    {
        await using var c = new NpgsqlConnection(Direct);
        await c.OpenAsync();
        var (got, _) = await Q<bool>(c, $"pg_try_advisory_lock({key})");
        if (got) await Q<bool>(c, $"pg_advisory_unlock({key})");
        return got;
    }

    [Fact]
    public async Task Versions()
    {
        await using var c = new NpgsqlConnection(Direct);
        await c.OpenAsync();
        var (pg, _) = await Q<string>(c, "current_setting('server_version')");
        var show = await fx.BouncerOff.ExecAsync(["sh", "-c",
            "PGPASSWORD=postgres psql -h 127.0.0.1 -p 6432 -U postgres -tA -c 'SHOW VERSION' pgbouncer"]);
        var npgsql = typeof(NpgsqlConnection).Assembly.GetName().Version;
        Log($"Versions: PostgreSQL {pg}; PgBouncer SHOW VERSION = {show.Stdout.Trim()} {show.Stderr.Trim()}; Npgsql {npgsql}; image {PgBouncerFixture.Image}");
        Assert.StartsWith("17.", pg);
        Assert.Contains("PgBouncer 1.26.1", show.Stdout);
    }

    // (a) A session-level advisory lock, pool of 1 server connection.
    [Fact]
    public async Task Session_advisory_lock_pool_of_one()
    {
        const long key = 1001;
        await using var a = Instance(fx.BouncerOff, "lock_p1");
        await using var b = Instance(fx.BouncerOff, "lock_p1");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();

        var lockA = await Q<bool>(ca, $"pg_try_advisory_lock({key})");
        var lockB = await Q<bool>(cb, $"pg_try_advisory_lock({key})");
        var holders = await LockHolders(key);
        var direct = await DirectTryLock(key);
        Log($"Lock pool1: A try_lock={lockA.Value} pid={lockA.Pid}; B try_lock={lockB.Value} pid={lockB.Pid}; holders={holders}; direct try_lock={direct}");

        await ca.CloseAsync();
        await cb.CloseAsync();
        var afterClose = await LockHolders(key);
        Log($"Lock pool1: after both app connections closed, holders={afterClose}");

        await using var ca2 = await a.OpenConnectionAsync();
        var unlock1 = await Q<bool>(ca2, $"pg_advisory_unlock({key})");
        var mid = await LockHolders(key);
        var unlock2 = await Q<bool>(ca2, $"pg_advisory_unlock({key})");
        var end = await LockHolders(key);
        Log($"Lock pool1: unlock#1={unlock1.Value} pid={unlock1.Pid} holders={mid}; unlock#2={unlock2.Value} pid={unlock2.Pid} holders={end}");

        Assert.True(lockA.Value);
        Assert.True(lockB.Value);              // a second instance "gets" the lock
        Assert.Equal(lockA.Pid, lockB.Pid);    // because both ran on the same server connection
        Assert.Equal(lockA.Pid.ToString(), holders);
        Assert.False(direct);
        Assert.Equal(lockA.Pid.ToString(), afterClose);   // closing the app connections does not release it
        Assert.True(unlock1.Value);
        Assert.Equal(lockA.Pid.ToString(), mid);           // stacked twice, so one unlock is not enough
        Assert.True(unlock2.Value);
        Assert.Equal("none", end);
    }

    // (a) A session-level advisory lock, pool of 2: the unlock runs on the other server connection.
    [Fact]
    public async Task Session_advisory_lock_unlock_lands_on_other_server_connection()
    {
        const long key = 1002;
        await using var a = Instance(fx.BouncerOff, "lock_p2");
        await using var b = Instance(fx.BouncerOff, "lock_p2");
        await using var c = Instance(fx.BouncerOff, "lock_p2");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();
        await using var cc = await c.OpenConnectionAsync();
        var notices = new ConcurrentQueue<string>();
        ca.Notice += (_, e) => notices.Enqueue($"{e.Notice.Severity} {e.Notice.SqlState} {e.Notice.MessageText}");

        var lockA = await Q<bool>(ca, $"pg_try_advisory_lock({key})");
        await using var tx = await cc.BeginTransactionAsync();               // another request busy in a transaction
        var busy = await Q<int>(cc, "1");
        var unlockA = await Q<bool>(ca, $"pg_advisory_unlock({key})");
        var holdersAfterUnlock = await LockHolders(key);
        await tx.CommitAsync();
        var lockB = await Q<bool>(cb, $"pg_try_advisory_lock({key})");
        var holdersEnd = await LockHolders(key);
        Log($"Lock pool2: A lock={lockA.Value} pid={lockA.Pid}; C in transaction pid={busy.Pid}; A unlock={unlockA.Value} pid={unlockA.Pid}; " +
            $"notice=[{string.Join(" | ", notices)}]; holders after unlock={holdersAfterUnlock}");
        Log($"Lock pool2: after C commits, B try_lock={lockB.Value} pid={lockB.Pid}; holders={holdersEnd}");

        // clean up the leaked lock on the server connection that holds it
        var cleanup = await Q<string>(cb, "pg_advisory_unlock_all()::text");

        Assert.True(lockA.Value);
        Assert.Equal(lockA.Pid, busy.Pid);
        Assert.NotEqual(lockA.Pid, unlockA.Pid);
        Assert.False(unlockA.Value);
        Assert.Contains(notices, n => n.Contains("you don't own a lock of type ExclusiveLock"));
        Assert.Equal(lockA.Pid.ToString(), holdersAfterUnlock);
        Assert.Equal(lockA.Pid, lockB.Pid);
        Assert.True(lockB.Value);
        Assert.Equal(lockA.Pid.ToString(), holdersEnd);
        Assert.Equal(lockA.Pid, cleanup.Pid);
    }

    // (b) SET outside a transaction stays on the server connection and reaches the next client.
    [Fact]
    public async Task Set_leaks_to_other_clients()
    {
        await using var a = Instance(fx.BouncerOff, "set_p1");
        await using var b = Instance(fx.BouncerOff, "set_p1");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();

        await Exec(ca, "SET statement_timeout = '1234ms'");
        await Exec(ca, "SET search_path = tenant_a, public");
        var aPid = await Q<int>(ca, "1");
        var bTimeout = await Q<string>(cb, "current_setting('statement_timeout')");
        var bPath = await Q<string>(cb, "current_setting('search_path')");
        var sw = Stopwatch.StartNew();
        string sleep;
        try { await Q<string>(cb, "pg_sleep(2)::text"); sleep = "completed"; }
        catch (PostgresException e) { sleep = $"{e.SqlState} {e.MessageText}"; }
        var sleepSeconds = sw.Elapsed.TotalSeconds;
        Log($"SET leak: A set statement_timeout and search_path on pid={aPid.Pid}; B sees statement_timeout={bTimeout.Value} search_path={bPath.Value} pid={bTimeout.Pid}");
        Log($"SET leak: B runs pg_sleep(2): {sleep} after {sleepSeconds:0.0} s");

        Assert.Equal(aPid.Pid, bTimeout.Pid);
        Assert.Equal("1234ms", bTimeout.Value);
        Assert.Equal("tenant_a, public", bPath.Value);
        Assert.StartsWith("57014", sleep);
    }

    // (b) The working alternative: SET LOCAL inside a transaction ends with the transaction.
    [Fact]
    public async Task Set_local_does_not_leak()
    {
        await using var a = Instance(fx.BouncerOff, "setlocal_p1");
        await using var b = Instance(fx.BouncerOff, "setlocal_p1");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();

        await using (var tx = await ca.BeginTransactionAsync())
        {
            await Exec(ca, "SET LOCAL statement_timeout = '1234ms'");
            var inside = await Q<string>(ca, "current_setting('statement_timeout')");
            Log($"SET LOCAL: A inside its transaction statement_timeout={inside.Value} pid={inside.Pid}");
            Assert.Equal("1234ms", inside.Value);
            await tx.CommitAsync();
        }
        var bTimeout = await Q<string>(cb, "current_setting('statement_timeout')");
        Log($"SET LOCAL: after A commits, B sees statement_timeout={bTimeout.Value} pid={bTimeout.Pid}");
        Assert.Equal("0", bTimeout.Value);
    }

    // (b) A setting passed as a startup parameter (Options=-c ...) instead of SET.
    [Fact]
    public async Task Options_startup_parameter()
    {
        await using var a = Instance(fx.BouncerOff, "options_p1", extra: "Options=-c statement_timeout=1234");
        string result;
        try
        {
            await using var ca = await a.OpenConnectionAsync();
            var t = await Q<string>(ca, "current_setting('statement_timeout')");
            result = $"opened, statement_timeout={t.Value}";
        }
        catch (Exception e) { result = $"{e.GetType().Name}: {(e as PostgresException)?.SqlState} {e.Message}"; }
        Log($"Options: connection string Options=-c statement_timeout=1234 through PgBouncer: {result}");
        Assert.Contains("08P01: unsupported startup parameter in options: statement_timeout", result);
    }

    // Npgsql's own reset on close (No Reset On Close=false, the default) through PgBouncer.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Npgsql_reset_on_close_hits_other_clients(bool noResetOnClose)
    {
        const long key = 3001;
        var db = noResetOnClose ? "noreset_p1" : "reset_p1";
        await using var y = Instance(fx.BouncerOff, db, noResetOnClose: true);
        await using var x = Instance(fx.BouncerOff, db, noResetOnClose: noResetOnClose);
        await using var cy = await y.OpenConnectionAsync();
        await using (var cx0 = await x.OpenConnectionAsync()) await Q<int>(cx0, "1");   // X uses a connection and returns it to its pool

        await Exec(cy, "SET statement_timeout = '4321ms'");
        var yLock = await Q<bool>(cy, $"pg_try_advisory_lock({key})");
        var before = await LockHolders(key);

        await using var cx = await x.OpenConnectionAsync();                         // X takes it out of its pool again
        var xSees = await Q<string>(cx, "current_setting('statement_timeout')");
        var after = await LockHolders(key);
        var ySees = await Q<string>(cy, "current_setting('statement_timeout')");
        Log($"Reset (X No Reset On Close={noResetOnClose}): Y set statement_timeout=4321ms and took lock={yLock.Value} on pid={yLock.Pid}, holders={before}; " +
            $"X reopens: X sees statement_timeout={xSees.Value} pid={xSees.Pid}; holders now={after}; Y sees statement_timeout={ySees.Value}");

        await Q<string>(cy, "pg_advisory_unlock_all()::text");
        Assert.True(yLock.Value);
        Assert.Equal(yLock.Pid.ToString(), before);
        Assert.Equal(yLock.Pid, xSees.Pid);
        if (noResetOnClose)
        {
            Assert.Equal("4321ms", xSees.Value);
            Assert.Equal(yLock.Pid.ToString(), after);
            Assert.Equal("4321ms", ySees.Value);
        }
        else
        {
            Assert.Equal("0", xSees.Value);         // X's DISCARD ALL reset Y's setting...
            Assert.Equal("none", after);            // ...and released Y's advisory lock
            Assert.Equal("0", ySees.Value);
        }
    }

    static async Task<string> Prepared(NpgsqlConnection c, string prefix, bool prepare)
    {
        await using var cmd = new NpgsqlCommand($"SELECT '{prefix}:' || $1::text || ':' || pg_backend_pid()", c);
        cmd.Parameters.Add(new NpgsqlParameter { Value = "x" });
        if (prepare) await cmd.PrepareAsync();
        try { return (string)(await cmd.ExecuteScalarAsync())!; }
        catch (PostgresException e) { return $"error {e.SqlState} {e.MessageText}"; }
    }

    static async Task<string> TryPrepared(NpgsqlConnection c, string prefix)
    {
        try { return await Prepared(c, prefix, prepare: true); }
        catch (PostgresException e) { return $"error {e.SqlState} {e.MessageText}"; }
    }

    // (c) Explicit Prepare() from two instances on one server connection.
    [Theory]
    [InlineData(0)]
    [InlineData(200)]
    public async Task Explicit_prepare_two_instances_pool_of_one(int maxPrepared)
    {
        var bouncer = maxPrepared == 0 ? fx.BouncerOff : fx.BouncerOn;
        await using var a = Instance(bouncer, "prep_p1");
        await using var b = Instance(bouncer, "prep_p1");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();

        var ra = await TryPrepared(ca, "A");
        var rb = await TryPrepared(cb, "B");
        var ra2 = await TryPrepared(ca, "A");   // already prepared on this connection: Npgsql reuses it
        Log($"Prepare pool1 max_prepared_statements={maxPrepared}: A prepare+run -> {ra}; B prepare+run -> {rb}; A runs again -> {ra2}");

        Assert.StartsWith("A:x:", ra);
        Assert.StartsWith("A:x:", ra2);
        if (maxPrepared == 0) Assert.StartsWith("error 42P05", rb);
        else Assert.StartsWith("B:x:", rb);
    }

    // (c) Explicit Prepare(), pool of 2: B's statement name points at A's statement on the other server connection.
    [Theory]
    [InlineData(0)]
    [InlineData(200)]
    public async Task Explicit_prepare_runs_another_clients_statement(int maxPrepared)
    {
        var bouncer = maxPrepared == 0 ? fx.BouncerOff : fx.BouncerOn;
        await using var a = Instance(bouncer, "prepw_p2");
        await using var b = Instance(bouncer, "prepw_p2");
        await using var c = Instance(bouncer, "prepw_p2");
        await using var d = Instance(bouncer, "prepw_p2");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();
        await using var cc = await c.OpenConnectionAsync();
        await using var cd = await d.OpenConnectionAsync();

        var txC = await cc.BeginTransactionAsync();
        var pinC = await Q<int>(cc, "1");                 // C holds one server connection
        var ra = await TryPrepared(ca, "A");              // so A prepares on the other one
        var txD = await cd.BeginTransactionAsync();
        var pinD = await Q<int>(cd, "1");                 // D holds A's server connection
        await txC.CommitAsync();
        var rb = await TryPrepared(cb, "B");              // so B prepares on the one C released
        await txD.CommitAsync();                          // A's server connection is now the most recently released
        var rb2 = await TryPrepared(cb, "B");  // already prepared on this connection: Npgsql reuses it, no Parse
        Log($"Prepare pool2 max_prepared_statements={maxPrepared}: C pins pid={pinC.Pid}; A prepare+run -> {ra}; D pins pid={pinD.Pid}; " +
            $"B prepare+run -> {rb}; B runs its prepared command again -> {rb2}");

        Assert.StartsWith("A:x:", ra);
        Assert.StartsWith("B:x:", rb);
        Assert.Equal(ra.Split(':')[2], pinD.Pid.ToString());
        if (maxPrepared == 0) Assert.StartsWith("A:x:", rb2);  // B's command returned A's result
        else Assert.StartsWith("B:x:", rb2);
    }

    // (c) Npgsql automatic preparation under load: 4 instances x 2 workers x 150 commands, pool of 2.
    [Theory]
    [InlineData(0)]
    [InlineData(200)]
    public async Task Auto_prepare_under_load(int maxPrepared)
    {
        var bouncer = maxPrepared == 0 ? fx.BouncerOff : fx.BouncerOn;
        var instances = Enumerable.Range(0, 4)
            .Select(i => Instance(bouncer, "auto_p2", extra: "Max Auto Prepare=10;Auto Prepare Min Usages=2")).ToArray();
        var outcomes = new ConcurrentDictionary<string, int>();
        void Count(string k) => outcomes.AddOrUpdate(k, 1, (_, n) => n + 1);

        var sw = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(w => Task.Run(async () =>
        {
            var inst = w % 4;
            var conn = await instances[inst].OpenConnectionAsync();
            for (var i = 0; i < 150; i++)
            {
                try
                {
                    await using var cmd = new NpgsqlCommand($"SELECT 'i{inst}:' || $1::text", conn);
                    cmd.Parameters.Add(new NpgsqlParameter { Value = i.ToString() });
                    var r = (string)(await cmd.ExecuteScalarAsync())!;
                    Count(r == $"i{inst}:{i}" ? "ok" : "wrong result");
                }
                catch (PostgresException e) { Count($"error {e.SqlState}"); }
                catch (Exception e) { Count(e.GetType().Name); }
                if (conn.State != System.Data.ConnectionState.Open)
                {
                    await conn.DisposeAsync();
                    conn = await instances[inst].OpenConnectionAsync();
                }
            }
            await conn.DisposeAsync();
        })));
        foreach (var i in instances) await i.DisposeAsync();

        var summary = string.Join(", ", outcomes.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}={kv.Value}"));
        Log($"Auto prepare max_prepared_statements={maxPrepared}: 1200 commands in {sw.Elapsed.TotalSeconds:0.0} s: {summary}");

        Assert.Equal(1200, outcomes.Values.Sum());
        if (maxPrepared == 0) Assert.True(outcomes.GetValueOrDefault("ok") < 1200);
        else Assert.Equal(1200, outcomes.GetValueOrDefault("ok"));
    }

    // (d) LISTEN through PgBouncer.
    [Fact]
    public async Task Listen_notify()
    {
        await using var a = Instance(fx.BouncerOff, "listen_p1");
        await using var b = Instance(fx.BouncerOff, "listen_p1");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();
        var gotA = new ConcurrentQueue<string>();
        var gotB = new ConcurrentQueue<string>();
        ca.Notification += (_, e) => gotA.Enqueue($"{e.Channel}:{e.Payload}");
        cb.Notification += (_, e) => gotB.Enqueue($"{e.Channel}:{e.Payload}");

        await Exec(ca, "LISTEN orders_ch");
        var listenPid = await Q<int>(ca, "1");
        await using (var direct = new NpgsqlConnection(Direct))
        {
            await direct.OpenAsync();
            await Exec(direct, "NOTIFY orders_ch, 'one'");
        }
        var waited = await ca.WaitAsync(TimeSpan.FromSeconds(2));
        var countAfterWait = gotA.Count;
        var bPid = await Q<int>(cb, "1");
        await Task.Delay(200);
        var aPid = await Q<int>(ca, "1");
        await Task.Delay(200);
        Log($"LISTEN: A listened on pid={listenPid.Pid}; NOTIFY sent directly; A WaitAsync(2 s) returned {waited}, A notifications={countAfterWait}; " +
            $"then B query pid={bPid.Pid}, A query pid={aPid.Pid}; A got [{string.Join(",", gotA)}], B got [{string.Join(",", gotB)}]");

        Assert.False(waited);
        Assert.Equal(0, countAfterWait);
        Assert.Empty(gotA);
        Assert.Empty(gotB);
    }

    // (e) The working alternative: a transaction-scoped advisory lock.
    [Fact]
    public async Task Transaction_scoped_advisory_lock()
    {
        const long key = 4001;
        await using var a = Instance(fx.BouncerOff, "xact_p2");
        await using var b = Instance(fx.BouncerOff, "xact_p2");
        await using var ca = await a.OpenConnectionAsync();
        await using var cb = await b.OpenConnectionAsync();

        var txA = await ca.BeginTransactionAsync();
        var lockA = await Q<bool>(ca, $"pg_try_advisory_xact_lock({key})");
        var txB = await cb.BeginTransactionAsync();
        var tryB = await Q<bool>(cb, $"pg_try_advisory_xact_lock({key})");
        await txB.RollbackAsync();

        var txB2 = await cb.BeginTransactionAsync();
        var sw = Stopwatch.StartNew();
        var waitB = Q<string>(cb, $"pg_advisory_xact_lock({key})::text");
        await Task.Delay(1000);
        var waitingAfter1s = !waitB.IsCompleted;
        await txA.CommitAsync();
        var gotB = await waitB;
        var waitedSeconds = sw.Elapsed.TotalSeconds;
        var holdersInB = await LockHolders(key);
        await txB2.CommitAsync();
        var holdersEnd = await LockHolders(key);
        Log($"Xact lock: A try_xact_lock={lockA.Value} pid={lockA.Pid}; B try_xact_lock={tryB.Value} pid={tryB.Pid}; " +
            $"B blocking xact_lock still waiting after 1 s={waitingAfter1s}, got it {waitedSeconds:0.0} s after asking (A committed at 1 s) on pid={gotB.Pid}; holders={holdersInB}; after B commits holders={holdersEnd}");

        Assert.True(lockA.Value);
        Assert.False(tryB.Value);
        Assert.NotEqual(lockA.Pid, tryB.Pid);
        Assert.True(waitingAfter1s);
        Assert.Equal(gotB.Pid.ToString(), holdersInB);
        Assert.Equal("none", holdersEnd);
    }
}
