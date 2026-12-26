using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Npgsql;

// usage: App <connection string> <label> <shapes|sweep>
CultureInfo.DefaultThreadCurrentCulture = CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
var (conn, label, mode) = (args[0], args[1], args[2]);
const int Reps = 7;
string V(Type t) => FileVersionInfo.GetVersionInfo(t.Assembly.Location).ProductVersion!.Split('+')[0];
var ver = V(typeof(DbContext));
Console.WriteLine($"VERSIONS|{label}|ef {ver}|provider {V(typeof(NpgsqlDbContextOptionsBuilderExtensions))}|npgsql {V(typeof(NpgsqlConnection))}|runtime {Environment.Version}");
var sizes = mode == "shapes" ? new[] { 1, 20, 0 } : new[] { 100, 500, 1000, 2500, 5000 };
var bad = 0;
using (var warm = new Db(conn)) warm.Parents.Count();
foreach (var size in sizes)
{
    using var db = new Db(conn);
    foreach (var shape in mode == "shapes" ? new[] { "A", "B", "C" } : new[] { "A" })
    {
        var want = Reference(conn, size, shape);
        var cases = Cases(db, size, shape);
        var times = cases.ToDictionary(c => c.Name, _ => new List<double>());
        var got = new Dictionary<string, (int, string)>();
        foreach (var c in cases)
            try { got[c.Name] = Hash(c.Run()); }
            catch (InvalidOperationException e) { got[c.Name] = (-1, "THROWS " + e.Message); }
        for (var i = 0; i < Reps; i++)
            foreach (var c in (i % 2 == 0 ? cases : cases.AsEnumerable().Reverse()).Where(c => got[c.Name].Item1 >= 0))
            {
                var sw = Stopwatch.StartNew(); var rows = c.Run(); sw.Stop();
                times[c.Name].Add(sw.Elapsed.TotalMilliseconds);
                if (Hash(rows) != got[c.Name]) { bad++; Console.WriteLine($"UNSTABLE|{label}|{ver}|{c.Name}|{size}"); }
            }
        foreach (var c in cases)
        {
            var (p1, p2) = (Explain(db, c), Explain(db, c));
            var t = times[c.Name].Order().DefaultIfEmpty(-1).ToList();
            var same = got[c.Name] == want;
            if (got[c.Name].Item1 < 0) Console.WriteLine($"THROWS|{label}|{ver}|{c.Name}|{size}|{got[c.Name].Item2}");
            else if (!same) bad++;
            if (p1.Read != p2.Read) bad++;
            var sql = c.Cmd().CommandText;
            var form = sql.Contains("ROW_NUMBER") ? "ROW_NUMBER" : sql.Contains("LATERAL") ? "LATERAL" : "SUBQUERY";
            Console.WriteLine(FormattableString.Invariant($"R|{label}|{ver}|{shape}|{c.Name}|{(size == 0 ? "all" : size)}|{form}|rows={got[c.Name].Item1}|same={same}|read={p1.Read}|read2={p2.Read}|buffers={p1.Buffers}|temp={p1.Temp}|ms={t[t.Count / 2]:F1}|min={t[0]:F1}|max={t[^1]:F1}|{p1.Tree}"));
            if (size == 20) Console.WriteLine($"SQL|{label}|{ver}|{c.Name}|{sql.ReplaceLineEndings(" ")}");
        }
    }
}
return bad == 0 ? 0 : 3;

static List<Case> Cases(Db db, int size, string shape)
{
    var ps = db.Parents.AsNoTracking();
    if (size != 0) ps = ps.Where(p => p.GroupId == size);
    static string E(Child? c) => c == null ? "none" : $"{c.Id},{c.ParentId},{c.CreatedAt:O},{c.Status},{c.Note}";
    static string D(Dto? d) => d == null ? "none" : $"{d.CreatedAt:O},{d.Status}";
    static string F(DateTime? at, string? status) => at == null ? "none" : $"{at:O},{status}";
    return shape switch
    {
        "A" => [
            Case.Of("A-original", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).First() }), x => (x.Id, E(x.Latest))),
            Case.Of("A-W1", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).Select(c => new { ParentId = p.Id, Row = c }).First() }), x => (x.Id, E(x.Latest?.Row))),
            Case.Of("A-W2", ps.Select(p => new { p.Id, Latest = p.Children.First(c => c.Id == p.Children.OrderByDescending(v => v.CreatedAt).Select(v => v.Id).First()) }), x => (x.Id, E(x.Latest))),
            Case.Of("A-originalD", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).FirstOrDefault() }), x => (x.Id, E(x.Latest))),
            Case.Of("A-W1D", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).Select(c => new { ParentId = p.Id, Row = c }).FirstOrDefault() }), x => (x.Id, E(x.Latest?.Row))),
            Case.Of("A-W2D", ps.Select(p => new { p.Id, Latest = p.Children.FirstOrDefault(c => c.Id == p.Children.OrderByDescending(v => v.CreatedAt).Select(v => v.Id).FirstOrDefault()) }), x => (x.Id, E(x.Latest)))],
        "B" => [
            Case.Of("B-original", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).Take(1).Select(c => new Dto { CreatedAt = c.CreatedAt, Status = c.Status }).FirstOrDefault() }), x => (x.Id, D(x.Latest))),
            Case.Of("B-W1", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).Take(1).Select(c => new Dto { ParentId = p.Id, CreatedAt = c.CreatedAt, Status = c.Status }).FirstOrDefault() }), x => (x.Id, D(x.Latest)))],
        _ => [
            Case.Of("C-original", from p in ps let l = p.Children.OrderByDescending(c => c.CreatedAt).FirstOrDefault() select new { p.Id, At = (DateTime?)l.CreatedAt, l.Status }, x => (x.Id, F(x.At, x.Status))),
            Case.Of("C-W1", ps.Select(p => new { p.Id, Latest = p.Children.OrderByDescending(c => c.CreatedAt).Select(c => new Dto { ParentId = p.Id, CreatedAt = c.CreatedAt, Status = c.Status }).FirstOrDefault() }), x => (x.Id, D(x.Latest))),
            Case.Of("C-C2", ps.Select(p => new { p.Id, At = p.Children.OrderByDescending(c => c.CreatedAt).Select(c => (DateTime?)c.CreatedAt).FirstOrDefault(), Status = p.Children.OrderByDescending(c => c.CreatedAt).Select(c => c.Status).FirstOrDefault() }), x => (x.Id, F(x.At, x.Status)))]
    };
}

static (int, string) Hash(List<(int Id, string Line)> rows)
{
    var text = string.Join('\n', rows.OrderBy(r => r.Id).Select(r => $"{r.Id}:{r.Line}"));
    return (rows.Count, Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16]);
}

static (int, string) Reference(string conn, int size, string shape)
{
    using var c = new NpgsqlConnection(conn); c.Open();
    using var cmd = new NpgsqlCommand("""
        SELECT p."Id", c."Id", c."CreatedAt", c."Status", c."Note" FROM "Parents" p
        LEFT JOIN (SELECT DISTINCT ON ("ParentId") * FROM "Children" ORDER BY "ParentId", "CreatedAt" DESC) c ON c."ParentId" = p."Id"
        WHERE @g = 0 OR p."GroupId" = @g
        """, c);
    cmd.Parameters.AddWithValue("g", size); cmd.CommandTimeout = 300;
    var rows = new List<(int, string)>();
    using var r = cmd.ExecuteReader();
    while (r.Read())
    {
        var id = r.GetInt32(0);
        rows.Add((id, r.IsDBNull(1) ? "none" : shape == "A"
            ? $"{r.GetInt32(1)},{id},{r.GetDateTime(2):O},{r.GetString(3)},{r.GetString(4)}"
            : $"{r.GetDateTime(2):O},{r.GetString(3)}"));
    }
    return Hash(rows);
}

static Plan Explain(Db db, Case c)
{
    using var cmd = c.Cmd();
    cmd.CommandText = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + cmd.CommandText;
    cmd.CommandTimeout = 300;
    if (cmd.Connection!.State != System.Data.ConnectionState.Open) cmd.Connection.Open();
    using var doc = JsonDocument.Parse((string)cmd.ExecuteScalar()!);
    var root = doc.RootElement[0].GetProperty("Plan");
    double read = 0; var tree = new StringBuilder();
    double N(JsonElement e, string k) => e.TryGetProperty(k, out var v) ? v.GetDouble() : 0;
    void Walk(JsonElement n, int depth)
    {
        var loops = N(n, "Actual Loops");
        var rel = n.TryGetProperty("Relation Name", out var r) ? r.GetString() : null;
        var type = n.GetProperty("Node Type").GetString();
        if (rel == "Children") read += (N(n, "Actual Rows") + N(n, "Rows Removed by Filter") + N(n, "Rows Removed by Index Recheck")) * loops;
        tree.Append(FormattableString.Invariant($"{(depth == 0 ? "" : " > ")}{depth}:{type}{(rel == null ? "" : " " + rel)}{(n.TryGetProperty("Index Name", out var ix) ? " using " + ix.GetString() : "")} {N(n, "Actual Rows")}x{loops}"));
        if (n.TryGetProperty("Plans", out var kids)) foreach (var k in kids.EnumerateArray()) Walk(k, depth + 1);
    }
    Walk(root, 0);
    return new((long)Math.Round(read), (long)(N(root, "Shared Hit Blocks") + N(root, "Shared Read Blocks")), (long)N(root, "Temp Read Blocks"), tree.ToString());
}

record Plan(long Read, long Buffers, long Temp, string Tree);

class Case(string name, Func<List<(int, string)>> run, Func<DbCommand> cmd)
{
    public string Name => name;
    public List<(int, string)> Run() => run();
    public DbCommand Cmd() => cmd();
    public static Case Of<T>(string name, IQueryable<T> q, Func<T, (int, string)> fmt) =>
        new(name, () => q.ToList().Select(fmt).ToList(), () => q.CreateDbCommand());
}

public class Parent { public int Id { get; set; } public int GroupId { get; set; } public string Name { get; set; } = ""; public List<Child> Children { get; set; } = []; }
public class Child { public int Id { get; set; } public int ParentId { get; set; } public DateTime CreatedAt { get; set; } public string Status { get; set; } = ""; public string Note { get; set; } = ""; }
public class Dto { public int ParentId { get; set; } public DateTime CreatedAt { get; set; } public string Status { get; set; } = ""; }
public class Db(string conn) : DbContext
{
    public DbSet<Parent> Parents => Set<Parent>();
    public DbSet<Child> Children => Set<Child>();
    protected override void OnConfiguring(DbContextOptionsBuilder o) => o.UseNpgsql(conn, n => n.CommandTimeout(300));
}
