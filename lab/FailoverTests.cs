using System.Diagnostics;
using Npgsql;
namespace Lab;

// Two PostgreSQL 17 servers with streaming replication. The old primary is killed, the standby is promoted, and the old
// primary comes back as a standby at the same address. The client uses the name pgdb.test (from /etc/hosts), or both addresses.
public sealed class FailoverTests(ITestOutputHelper output)
{
    const string OldIp = "172.29.0.11", NewIp = "172.29.0.12", Auth = "Username=postgres;Password=lab;Database=postgres;Timeout=3;Command Timeout=5";
    readonly Stopwatch _clock = Stopwatch.StartNew();

    static async Task<string> Sh(string cmd, bool check = true)
    {
        var p = Process.Start(new ProcessStartInfo("bash", ["-c", cmd]) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        var o = p.StandardOutput.ReadToEndAsync(); var e = p.StandardError.ReadToEndAsync(); await p.WaitForExitAsync();
        if (check && p.ExitCode != 0) throw new Exception($"{cmd}: {await o} {await e}");
        return (await o).Trim();
    }
    static Task<string> In(string box, string cmd) => Sh($"docker exec -u postgres -e PGPASSWORD=lab {box} bash -c '{cmd}'");
    static Task Name(string ip) => Sh($"sudo sed -i '/pgdb.test/d' /etc/hosts && echo '{ip} pgdb.test' | sudo tee -a /etc/hosts >/dev/null");
    const string Bin = "/usr/lib/postgresql/17/bin", Data = "/tmp/data";
    static Task Start(string box) => In(box, $"{Bin}/pg_ctl -D {Data} -w -l /tmp/log -o \"-c listen_addresses=*\" start >/dev/null");
    static async Task Base(string box, string from) { await In(box, $"rm -rf {Data} && {Bin}/pg_basebackup -h {from} -U postgres -D {Data} -R -X stream -c fast"); await Start(box); }

    async Task Up()
    {
        await Sh("docker rm -f pg-old pg-new", false); await Sh("docker network rm labnet", false);
        await Sh("docker network create --subnet 172.29.0.0/24 labnet");
        await Sh($"docker run -d --name pg-old --network labnet --ip {OldIp} --entrypoint sleep postgres:17 infinity");
        await Sh($"docker run -d --name pg-new --network labnet --ip {NewIp} --entrypoint sleep postgres:17 infinity");
        await In("pg-old", $"echo lab > /tmp/pw && {Bin}/initdb -D {Data} -U postgres --pwfile=/tmp/pw -A scram-sha-256 >/dev/null && echo \"host all all all scram-sha-256\" >> {Data}/pg_hba.conf && echo \"host replication all all scram-sha-256\" >> {Data}/pg_hba.conf");
        await Start("pg-old"); await Base("pg-new", OldIp); await Name(OldIp);
        await Write($"Host={OldIp};{Auth};Pooling=false", "create table t(id int generated always as identity)");
        for (var i = 0; await Write($"Host={NewIp};{Auth};Pooling=false", "select * from t") != "ok"; i++) { Assert.True(i < 100); await Task.Delay(100); }
    }
    static async Task Failover() { await In("pg-old", $"{Bin}/pg_ctl -D {Data} -m immediate stop >/dev/null"); await In("pg-new", $"{Bin}/pg_ctl -D {Data} -w promote >/dev/null"); }
    static Task Rejoin() => Base("pg-old", NewIp);
    static async Task<string> Role(string ip)
    {
        await using var c = new NpgsqlConnection($"Host={ip};{Auth};Pooling=false"); await c.OpenAsync();
        await using var q = new NpgsqlCommand("select pg_is_in_recovery()", c); return (bool)(await q.ExecuteScalarAsync())! ? "standby" : "primary";
    }

    static int _pid; static string _host = ""; static bool? _transient;
    static async Task<string> Write(string cs, string sql = "insert into t default values", NpgsqlDataSource? source = null)
    {
        try
        {
            await using var c = source is null ? new NpgsqlConnection(cs) : source.CreateConnection(); await c.OpenAsync(); _pid = c.ProcessID;
            await using (var h = new NpgsqlCommand("select host(inet_server_addr())", c)) _host = (string)(await h.ExecuteScalarAsync())! == OldIp ? "old" : "new";
            await using var q = new NpgsqlCommand(sql, c); await q.ExecuteNonQueryAsync(); return "ok";
        }
        catch (PostgresException e) { if (e.SqlState == "25006") _transient = e.IsTransient; return e.SqlState; }
        catch (Exception e) { return e.GetType().Name + (e.InnerException is { } i ? ">" + i.GetType().Name : ""); }
    }
    // One write every 200 ms; returns the counts, the servers and how many server processes were used.
    static async Task<string> Traffic(string cs, double seconds, NpgsqlDataSource? source = null)
    {
        var seen = new List<string>(); var pids = new HashSet<int>();
        for (var sw = Stopwatch.StartNew(); sw.Elapsed.TotalSeconds < seconds; await Task.Delay(200)) { _host = "-"; var r = await Write(cs, source: source); seen.Add($"{r}/{_host}"); pids.Add(_pid); }
        return string.Join(", ", seen.GroupBy(x => x).Select(g => $"{g.Count()}x {g.Key}")) + $" ({pids.Count} connection(s))";
    }

    [Theory, InlineData("connection string"), InlineData("data source")]
    public async Task One_name(string kind)
    {
        await Up(); var cs = $"Host=pgdb.test;{Auth}";
        await using var source = kind == "data source" ? NpgsqlDataSource.Create(cs) : null;
        void Clear() { if (source is null) { using var c = new NpgsqlConnection(cs); NpgsqlConnection.ClearPool(c); } else source.Clear(); }
        void Say(string s) => output.WriteLine($"RESULT failover | one name, {kind} | {s}");
        Say("before: " + await Traffic(cs, 2, source));
        await Failover(); Say("old server down, new one promoted: " + await Traffic(cs, 2, source));
        await Rejoin(); Say($"roles now: old {await Role(OldIp)}, new {await Role(NewIp)}");
        Say("name still points to the old server, 15 s: " + await Traffic(cs, 15, source) + $"; 25006 IsTransient {_transient}");
        Clear(); Say("pool cleared, name still old: " + await Traffic(cs, 3, source));
        await Name(NewIp); Say("name points to the new server, pool NOT cleared, 30 s: " + await Traffic(cs, 30, source));
        Clear(); Say("pool cleared: " + await Traffic(cs, 5, source));
    }

    [Fact]
    public async Task All_hosts()
    {
        await Up();
        void Say(string s) => output.WriteLine($"RESULT failover | both hosts | {s}");
        var plain = $"Host={OldIp},{NewIp};{Auth}"; var primary = plain + ";Target Session Attributes=primary";
        try { await using var c = new NpgsqlConnection($"Host=pgdb.test;{Auth};Target Session Attributes=primary"); await c.OpenAsync(); Say("primary with ONE host: opened"); }
        catch (Exception e) { Say($"primary with ONE host: {e.GetType().Name}: {e.Message}"); }
        Say("before, primary: " + await Traffic(primary, 2)); Say("before, no setting: " + await Traffic(plain, 2));
        var during = Task.Run(async () =>
        {
            var log = new List<string>(); string last = "";
            for (var sw = Stopwatch.StartNew(); sw.Elapsed.TotalSeconds < 45; await Task.Delay(200))
            {
                _host = "-"; var at = sw.Elapsed.TotalSeconds; var r = $"{await Write(primary)}/{_host}";
                if (r != last) log.Add($"{at:0.0}s {r}"); last = r;
            }
            return string.Join("; ", log);
        });
        await Task.Delay(1000); var t = Stopwatch.StartNew(); await Failover(); var promoted = t.Elapsed.TotalSeconds + 1; await Rejoin(); var back = t.Elapsed.TotalSeconds + 1;
        Say($"promoted at {promoted:0.0}s, old one back as a standby at {back:0.0}s; writes with primary (changes only): {await during}");
        Say($"roles now: old {await Role(OldIp)}, new {await Role(NewIp)}");
        Say("after, no setting: " + await Traffic(plain, 10)); Say("after, primary: " + await Traffic(primary, 10));
    }
}
