using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Configurations;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

public record Q(string Name, string Sql);
public record Out(string Text, long Ms, long Exit);

public static class Kit
{
    public static List<Q> Load(string file = "queries.sql") =>
        Regex.Split(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, file)).Replace("\r", ""), @"(?=^-- Q\d+\.)", RegexOptions.Multiline)
            .Skip(1).Select(p => new Q(Regex.Match(p, @"Q\d+").Value, p)).ToList();

    public static PostgreSqlContainer Pg(int v, bool preload = true, params string[] extra) =>
        new PostgreSqlBuilder($"postgres:{v}").WithDatabase("app")
            .WithCommand([.. (preload ? new[] { "-c", "shared_preload_libraries=pg_stat_statements" } : []), "-c", "max_connections=200", .. extra])
            .WithCreateParameterModifier(p => p.HostConfig.ShmSize = 1L << 30).Build();

    static int n;
    // The script goes into the container as a file and psql runs it there, over the local socket.
    public static async Task<Out> Psql(this IContainer c, string sql, string role = "postgres", string db = "app", string host = "")
    {
        var f = $"/tmp/s{Interlocked.Increment(ref n)}.sql";
        await c.CopyAsync(Encoding.UTF8.GetBytes(sql + "\n"), f, fileMode: UnixFileModes.UserRead | UnixFileModes.UserWrite | UnixFileModes.GroupRead | UnixFileModes.OtherRead);
        var sw = Stopwatch.StartNew();
        var r = await c.ExecAsync(["sh", "-c", $"psql -X -U {role} -d {db} {host} -f {f} 2>&1"]);
        return new(r.Stdout + r.Stderr, sw.ElapsedMilliseconds, r.ExitCode ?? -1);
    }
    public static Task<ExecResult> Sh(this IContainer c, string cmd) => c.ExecAsync(["bash", "-c", cmd + " 2>&1"]);
    public static async Task<string> One(this IContainer c, string sql, string db = "app")
    {
        var r = await c.ExecAsync(["psql", "-X", "-U", "postgres", "-d", db, "-qtAc", sql]);
        return (r.Stdout + r.Stderr).Trim();
    }
    public static string Err(string t) => string.Join(" / ", t.Split('\n').Where(l => l.Contains("ERROR:") || l.Contains("FATAL:")).Select(l => l[Math.Max(0, l.IndexOf("ERROR:"))..].Trim()));
}

public abstract class Fx(int v) : IAsyncLifetime
{
    public int V => v;
    public PostgreSqlContainer C = null!;
    public string Cs => C.GetConnectionString() + ";Maximum Pool Size=50;Include Error Detail=true";
    public const string Schema = """
        CREATE TABLE customers(id bigint PRIMARY KEY, name text, email text, phone text);
        CREATE TABLE orders(id bigint PRIMARY KEY, customer_id bigint NOT NULL REFERENCES customers(id), status text NOT NULL, total_cents bigint, created_at timestamptz);
        CREATE TABLE coupon_uses(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, customer_id bigint, code text);
        CREATE TABLE events(id bigint, at date NOT NULL, customer_id bigint REFERENCES customers(id), note text) PARTITION BY RANGE(at);
        """;
    public async Task InitializeAsync()
    {
        C = Kit.Pg(v); await C.StartAsync();
        var sw = Stopwatch.StartNew();
        var parts = string.Join("\n", Enumerable.Range(1, 12).Select(m => $"CREATE TABLE events_{m:00} PARTITION OF events FOR VALUES FROM ('2026-{m:00}-01') TO ('{(m == 12 ? "2027-01" : $"2026-{m + 1:00}")}-01');"));
        var r = await C.Psql("\\set ON_ERROR_STOP 1\n" + Schema + parts + """

            INSERT INTO customers SELECT g, 'Zsofia Planted', 'planted.zsofia@example.test', '7391846205' FROM generate_series(1,100000) g;
            INSERT INTO orders SELECT g, 1+g%100000, CASE WHEN g%3=0 THEN 'paid' ELSE 'planted_new' END, g%5000, timestamptz '2026-01-01' + g*interval '1 second' FROM generate_series(1,5000000) g;
            INSERT INTO coupon_uses(customer_id, code) SELECT g/2, 'PLANTED7391846205' FROM generate_series(1,5000000) g;
            INSERT INTO events SELECT g, date '2026-01-01' + (g%365)::int, 1+g%100000, 'Zsofia Planted' FROM generate_series(1,1200000) g;
            CREATE INDEX ix_events_at ON events(at); CREATE INDEX ix_events_at_twin ON events(at);
            CREATE INDEX ix_dup_a ON orders(status) WHERE status = 'planted_new'; CREATE INDEX ix_dup_b ON orders(status) WHERE status = 'planted_new';
            CREATE INDEX ix_good ON coupon_uses(customer_id, code);
            CREATE EXTENSION pg_stat_statements;
            CREATE ROLE monitor LOGIN; GRANT pg_read_all_stats TO monitor; GRANT SELECT ON ALL TABLES IN SCHEMA public TO monitor; ALTER ROLE monitor SET default_transaction_read_only = on;
            CREATE ROLE limited LOGIN; GRANT SELECT ON orders TO limited;
            CREATE ROLE appuser LOGIN;
            VACUUM ANALYZE;
            """);
        Assert.True(r.Exit == 0, r.Text);
        // A real broken index: a unique build that fails on the doubles; and a broken twin of a good index, made by a timeout.
        var b = await C.Psql("CREATE UNIQUE INDEX CONCURRENTLY ux_broken ON coupon_uses(customer_id, code);\nSET statement_timeout='300ms';\nCREATE INDEX CONCURRENTLY ix_good_brokentwin ON coupon_uses(customer_id, code);");
        await C.One("CREATE DATABASE noext"); await C.Psql(Schema, db: "noext");
        Info = $"{await C.One("SHOW server_version")}, filled in {sw.Elapsed.TotalSeconds:0} s; broken on purpose: {Kit.Err(b.Text)}";
    }
    public string Info = "";
    public Task DisposeAsync() => C.DisposeAsync().AsTask();
}
public class Fx14() : Fx(14); public class Fx16() : Fx(16); public class Fx18() : Fx(18);

public class V14(Fx14 f, ITestOutputHelper o) : Tests(f, o), IClassFixture<Fx14>;
public class V16(Fx16 f, ITestOutputHelper o) : Tests(f, o), IClassFixture<Fx16>;
public class V18(Fx18 f, ITestOutputHelper o) : Tests(f, o), IClassFixture<Fx18>;
