using System.Diagnostics;
using Microsoft.EntityFrameworkCore;

namespace D43b.EfStream;

public sealed class Line { public int Id { get; set; } public string Text { get; set; } = ""; }

public sealed class LinesDb(string cs, bool retry) : DbContext
{
    public DbSet<Line> Lines => Set<Line>();
    protected override void OnConfiguring(DbContextOptionsBuilder b) => b.UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); });
    protected override void OnModelCreating(ModelBuilder m)
    {
        m.Entity<Line>().ToTable("lines").HasKey(x => x.Id);
        m.Entity<Line>().Property(x => x.Id).HasColumnName("id");
        m.Entity<Line>().Property(x => x.Text).HasColumnName("text");
    }
}

// Started by the test as its own process, one per case, so that the peak memory of one case cannot leak into the next:
// "dotnet ef-stream-memory.dll <connection string> <on|off> <rows> <stream|list>".
public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 4) return 0;
        await using var db = new LinesDb(args[0], args[1] == "on");
        var rows = int.Parse(args[2]);
        await db.Lines.AsNoTracking().Take(1).ToListAsync();  // warm-up: model, pool, compiled code
        var baseline = StatusMb("VmHWM");
        var query = db.Lines.AsNoTracking().OrderBy(x => x.Id).Take(rows);

        long n = 0, chars = 0;
        double firstRow = 0, live = 0;
        var clock = Stopwatch.StartNew();
        if (args[3] == "list")
        {
            var list = await query.ToListAsync();
            live = GC.GetTotalMemory(true) / 1e6;
            foreach (var line in list) { n++; chars += line.Text.Length; }
        }
        else
            await foreach (var line in query.AsAsyncEnumerable())
            {
                if (n++ == 0)
                {
                    firstRow = clock.Elapsed.TotalSeconds;
                    live = GC.GetTotalMemory(true) / 1e6;  // what is alive when the first row is handed out
                }
                chars += line.Text.Length;
            }
        Console.WriteLine($"OUT {n} {chars} {StatusMb("VmHWM"):0} {baseline:0} {live:0.0} {firstRow:0.00}");
        return 0;
    }

    // VmHWM: the highest resident memory of this process so far, kept by Linux.
    static double StatusMb(string key) =>
        double.Parse(File.ReadLines("/proc/self/status").First(l => l.StartsWith(key)).Split(' ', StringSplitOptions.RemoveEmptyEntries)[^2]) * 1024 / 1e6;
}
