using System.Data;
using System.Diagnostics;
using System.Net.Sockets;
using Npgsql;
using Testcontainers.PostgreSql;

namespace SourceClaims;

// A leader holds an advisory lock on its own connection; then every packet between it and the server is dropped.
// When can another session take the lock, and when does the old leader's StateChange fire?
public sealed class LeaderLockTests(ITestOutputHelper output)
{
    record Result(string Name, double StatementAge, double LockFree, double Closed, double CommandFailed, string Error);

    [Fact]
    public async Task Drop_all_packets_while_the_leader_is_idle_or_runs_a_statement()
    {
        for (var run = 1; run <= 3; run++)
        {
            var all = await Task.WhenAll(Case(run, "idle, Timeout=15", false, 15), Case(run, "statement, Timeout=15", true, 15), Case(run, "statement, Timeout=3", true, 3));
            foreach (var r in all)
                output.WriteLine($"RESULT run {run} {r.Name}: seconds after the cut: lock free {r.LockFree:F1}, StateChange {r.Closed:F1}, command failed {r.CommandFailed:F1} ({r.Error}); statement was {r.StatementAge:F1}s old at the cut; both leaders for {Math.Max(0, r.Closed - r.LockFree):F1}s");
        }
    }

    static async Task<Result> Case(int run, string name, bool busy, int timeout)
    {
        await using var pg = new PostgreSqlBuilder("postgres:17.12-alpine")
            .WithCommand("-c", "tcp_keepalives_idle=5", "-c", "tcp_keepalives_interval=2", "-c", "tcp_keepalives_count=3", "-c", "tcp_user_timeout=11000").Build();
        await pg.StartAsync();
        var ip = pg.IpAddress; var b = new NpgsqlConnectionStringBuilder(pg.GetConnectionString());
        var cs = $"Host={ip};Port=5432;Username={b.Username};Password={b.Password};Database={b.Database};Pooling=false;Keepalive=5;Command Timeout=3;Timeout={timeout}";
        var clock = Stopwatch.StartNew(); double Now() => clock.Elapsed.TotalSeconds;
        double cut = double.NaN, closed = double.NaN, failed = double.NaN, free = double.NaN, started = double.NaN; var error = "none";

        var conn = new NpgsqlConnection(cs);
        await conn.OpenAsync();
        await using (var take = new NpgsqlCommand("select pg_try_advisory_lock(42)", conn)) Assert.True((bool)(await take.ExecuteScalarAsync())!);
        conn.StateChange += (_, e) => { if (e.CurrentState != ConnectionState.Open && double.IsNaN(closed)) closed = Now(); };
        Task<string> Try() => Sh.Run(20, "docker", "exec", pg.Id, "psql", "-U", b.Username!, "-d", b.Database!, "-Atc", "select pg_try_advisory_lock(42)");   // over the server's unix socket
        Assert.Equal("f", await Try());

        var work = Task.Run(async () =>
        {
            while (busy)
            {
                try { started = Now(); await using var cmd = new NpgsqlCommand("select pg_sleep(2)", conn); await cmd.ExecuteNonQueryAsync(); }
                catch (Exception ex) { failed = Now(); error = $"{ex.GetType().Name}: {ex.Message.Split('\n')[0]} / {ex.InnerException?.GetType().Name}"; return; }
            }
        });
        await Task.Delay(2500);                                                     // busy: about 0.5 s into the second statement
        var pid = await Sh.Run(20, "docker", "inspect", "-f", "{{.State.Pid}}", pg.Id);
        await Sh.Run(20, "sudo", "sh", "-c", $"iptables -I INPUT -s {ip} -j DROP && nsenter -t {pid} -n iptables -I INPUT -i eth0 -j DROP");
        cut = Now(); var age = busy ? cut - started : double.NaN;
        try
        {
            using (var probe = new TcpClient())
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await probe.ConnectAsync(ip, 5432, new CancellationTokenSource(1000).Token));   // the cut works
            while (Now() - cut < 90 && (double.IsNaN(free) || double.IsNaN(closed)))
            {
                if (double.IsNaN(free) && await Try() == "t") free = Now();
                await Task.Delay(100);
            }
            await Task.WhenAny(work, Task.Delay(5000));
        }
        finally { await Sh.Run(20, "sudo", "iptables", "-D", "INPUT", "-s", ip, "-j", "DROP"); }
        return new(name, age, free - cut, closed - cut, failed - cut, error);
    }
}
