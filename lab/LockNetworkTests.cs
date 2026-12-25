using System.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
namespace Lab;

// The network between one client and the server goes silent (iptables DROP on that client's port). Who finds out first?
public sealed class LockNetworkTests(ITestOutputHelper output) : IAsyncLifetime
{
    static readonly string[] Keep = ["-c", "tcp_keepalives_idle=5", "-c", "tcp_keepalives_interval=2", "-c", "tcp_keepalives_count=3"];
    readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").WithCommand(Keep).Build();
    public Task InitializeAsync() => _pg.StartAsync();
    public Task DisposeAsync() => _pg.DisposeAsync().AsTask();
    string Cs => $"Host={_pg.IpAddress};Port=5432;Username=postgres;Password=postgres;Database=postgres";

    static void Iptables(string args)
    {
        using var p = Process.Start(new ProcessStartInfo("sudo", "-n iptables " + args) { RedirectStandardError = true })!;
        var e = p.StandardError.ReadToEnd(); p.WaitForExit(); if (p.ExitCode != 0) throw new Exception($"iptables {args}: {e}");
    }
    void Cut(int port, bool on, bool both = true)
    {
        var f = on ? "-I" : "-D";
        Iptables($"{f} INPUT -p tcp -s {_pg.IpAddress} --dport {port} -j DROP");
        if (both) Iptables($"{f} OUTPUT -p tcp -d {_pg.IpAddress} --sport {port} -j DROP");
    }
    async Task<double?> Released(Stopwatch sw, int key, double max)
    {
        await using var obs = new NpgsqlConnection(Cs + ";Pooling=false"); await obs.OpenAsync();
        while (sw.Elapsed.TotalSeconds < max)
        {
            await using var q = new NpgsqlCommand($"select count(*) from pg_locks where locktype = 'advisory' and objid = {key}", obs);
            if ((long)(await q.ExecuteScalarAsync())! == 0) return sw.Elapsed.TotalSeconds;
            await Task.Delay(50);
        }
        return null;
    }
    static async Task<(NpgsqlConnection C, int Port)> Lead(string cs, int key)
    {
        var c = new NpgsqlConnection(cs); await c.OpenAsync();
        await using var q = new NpgsqlCommand($"select inet_client_port() from (select pg_try_advisory_lock({key})) x", c);
        return (c, (int)(await q.ExecuteScalarAsync())!);
    }
    static string F(double? d) => d is { } x ? $"{x:0.0} s" : "not seen";

    // The page's rule: Keepalive + Command Timeout below idle + count x interval (5 + 3 x 2 = 11 s here).
    [Theory] [InlineData(3, false)] [InlineData(30, false)] [InlineData(3, true)]
    public async Task Idle_lock_connection(int commandTimeout, bool userTimeout)
    {
        var late = 0;
        for (var i = 0; i < 6; i++)
        {
            var key = 100 + i;
            var (c, port) = await Lead($"{Cs};Pooling=false;Keepalive=5;Command Timeout={commandTimeout}" + (userTimeout ? ";Options=-c tcp_user_timeout=11000" : ""), key);
            double? closed = null; var sw = new Stopwatch(); var gone = new TaskCompletionSource();
            c.StateChange += (_, e) => { if (e.CurrentState != System.Data.ConnectionState.Open) { closed ??= sw.Elapsed.TotalSeconds; gone.TrySetResult(); } };
            await Task.Delay(TimeSpan.FromSeconds(6 + i * 0.9));
            Cut(port, true); sw.Start();
            try
            {
                var released = await Released(sw, key, 60);
                await Task.WhenAny(gone.Task, Task.Delay(TimeSpan.FromSeconds(Math.Max(1, 60 - sw.Elapsed.TotalSeconds))));
                if (closed is null || released < closed) late++;
                output.WriteLine($"  Command Timeout={commandTimeout} phase {i}: server released the lock after {F(released)}, client connection closed after {F(closed)}");
            }
            finally { Cut(port, false); }
            await c.DisposeAsync();
        }
        output.WriteLine($"RESULT idle lock connection, Command Timeout={commandTimeout}, tcp_user_timeout {(userTimeout ? "11 s" : "not set")}: server gave the lock away before the client noticed in {late} of 6");
        if (commandTimeout == 3) Assert.Equal(0, late);
    }

    // The leader works through the lock connection: the machine vanishes while a statement runs, so the answer is never acknowledged.
    [Theory] [InlineData(false)] [InlineData(true)]
    public async Task Vanished_during_a_statement(bool userTimeout)
    {
        var (c, port) = await Lead(Cs + ";Pooling=false" + (userTimeout ? ";Options=-c tcp_user_timeout=11000" : ""), 900);
        await using var work = new NpgsqlCommand("select pg_sleep(2)", c);
        var running = work.ExecuteNonQueryAsync();
        await Task.Delay(500);
        Cut(port, true); var sw = Stopwatch.StartNew();
        try
        {
            var released = await Released(sw, 900, 180);
            output.WriteLine($"RESULT vanished during a statement, keepalive settings on, tcp_user_timeout {(userTimeout ? "11 s" : "not set")}: server released the lock after {F(released)} (watched 180 s)");
        }
        finally { Cut(port, false); }
        try { await running; } catch { }
        await c.DisposeAsync();
    }
}
