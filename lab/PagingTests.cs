using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

// 10,000 orders on 100 dates (100 orders a date), read 50 at a time, newest date first, until an empty page.
// Missing = an order that was in the table from the first page to the last, and was on no page.
// Double  = an order that was on more than one page (extra times counted).
// Each of the 5 runs has its own new PostgreSQL container and its own random order of inserting.
public class Order
{
    public int Id { get; set; }
    public DateOnly OrderDate { get; set; }
    public string Status { get; set; } = "new";
    public decimal Total { get; set; }
}

public class ShopDb(DbContextOptions<ShopDb> o) : DbContext(o)
{
    public DbSet<Order> Orders => Set<Order>();
    protected override void OnModelCreating(ModelBuilder b) => b.Entity<Order>().Property(x => x.Id).ValueGeneratedNever();
}

public class PagingTests(ITestOutputHelper output)
{
    const int Rows = 10_000, Dates = 100, Size = 50;
    static readonly DateOnly First = new(2026, 1, 1);

    [Fact]
    public async Task Read_all_pages()
    {
        output.WriteLine("RESULT|run|sort|index|other writes|pages|missing|double|plans on pages 1,2,20,100,200");
        for (var run = 1; run <= 5; run++)
        {
            await using var pg = new PostgreSqlBuilder("postgres:18").Build();
            await pg.StartAsync();
            foreach (var index in new[] { "none", "date" })
                foreach (var writes in new[] { "none", "update" })
                    foreach (var sort in new[] { "date", "date+id" })
                        await One(pg.GetConnectionString(), run, sort, index, writes);

            // Changes that move the whole list: the id does not help, reading on from the last row does.
            foreach (var writes in new[] { "insert", "delete" })
                foreach (var sort in new[] { "date+id", "after last row" })
                    await One(pg.GetConnectionString(), run, sort, "none", writes);
        }
    }

    async Task One(string cs, int run, string sort, string index, string writes)
    {
        await using var data = NpgsqlDataSource.Create(cs);
        var options = new DbContextOptionsBuilder<ShopDb>().UseNpgsql(data).Options;
        var rnd = new Random(run * 1000);
        await using (var db = new ShopDb(options))
        {
            await db.Database.ExecuteSqlRawAsync("""DROP TABLE IF EXISTS "Orders" """);
            await db.Database.ExecuteSqlRawAsync(db.Database.GenerateCreateScript());
            var ids = Enumerable.Range(1, Rows).ToArray();
            rnd.Shuffle(ids);
            // Plain SQL, because SaveChanges sorts new rows by key and would undo the random order.
            await db.Database.ExecuteSqlAsync($"""
                INSERT INTO "Orders" ("Id", "OrderDate", "Status", "Total")
                SELECT x.id, {First} + (x.id % {Dates})::int, 'new', x.id % 97
                FROM unnest({ids}) WITH ORDINALITY AS x(id, n) ORDER BY x.n
                """);
            if (index == "date") await db.Database.ExecuteSqlRawAsync("""CREATE INDEX ON "Orders" ("OrderDate")""");
            await db.Database.ExecuteSqlRawAsync("""ANALYZE "Orders" """);
        }

        var seen = new Dictionary<int, int>();
        var deleted = new HashSet<int>();
        var plans = new List<string>();
        Order? last = null;
        var nextId = Rows;
        var page = 0;
        for (; page < 1000; page++)
        {
            await using var db = new ShopDb(options);
            IQueryable<Order> q = db.Orders.AsNoTracking();
            if (sort == "date")
                q = q.OrderByDescending(o => o.OrderDate).Skip(page * Size).Take(Size);
            else if (sort == "date+id")
                q = q.OrderByDescending(o => o.OrderDate).ThenByDescending(o => o.Id).Skip(page * Size).Take(Size);
            else
            {
                if (last is { } l) q = q.Where(o => o.OrderDate < l.OrderDate || (o.OrderDate == l.OrderDate && o.Id < l.Id));
                q = q.OrderByDescending(o => o.OrderDate).ThenByDescending(o => o.Id).Take(Size);
            }
            if (page is 0 or 1 or 19 or 99 or 199) plans.Add(await Plan(data, q));
            var rows = await q.ToListAsync();
            if (rows.Count == 0) break;
            last = rows[^1];
            foreach (var r in rows) seen[r.Id] = seen.GetValueOrDefault(r.Id) + 1;

            // What other people do between two pages, on their own connection.
            await using var other = new ShopDb(options);
            if (writes == "update")
            {
                var some = Enumerable.Range(0, 20).Select(_ => rnd.Next(1, Rows + 1)).ToArray();
                await other.Orders.Where(o => some.Contains(o.Id)).ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, "sent"));
            }
            else if (writes == "insert")
            {
                other.Add(new Order { Id = ++nextId, OrderDate = First.AddDays(Dates), Total = 1 });
                await other.SaveChangesAsync();
            }
            else if (writes == "delete")
            {
                var victim = rows[0].Id;
                await other.Orders.Where(o => o.Id == victim).ExecuteDeleteAsync();
                deleted.Add(victim);
            }
        }
        var missing = Enumerable.Range(1, Rows).Count(i => !seen.ContainsKey(i) && !deleted.Contains(i));
        var twice = seen.Values.Sum(n => n - 1);
        output.WriteLine($"RESULT|{run}|{sort}|{index}|{writes}|{page}|{missing}|{twice}|{string.Join(",", plans)}");
    }

    static async Task<string> Plan(NpgsqlDataSource data, IQueryable<Order> q)
    {
        await using var c = (NpgsqlCommand)q.CreateDbCommand();
        // An explained copy of the same command on its own connection.
        await using var con = await data.OpenConnectionAsync();
        await using var e = new NpgsqlCommand("EXPLAIN ANALYZE " + c.CommandText, con);
        foreach (NpgsqlParameter p in c.Parameters) e.Parameters.Add(p.Clone());
        var text = new List<string>();
        await using var r = await e.ExecuteReaderAsync();
        while (await r.ReadAsync()) text.Add(r.GetString(0));
        var all = string.Join("\n", text);
        return all.Contains("top-N") ? "top-N sort" : all.Contains("quicksort") ? "full sort" : all.Contains("external") ? "disk sort" : all.Contains("Index Scan") ? "index" : "other";
    }

    [Fact]
    public async Task Server_version()
    {
        await using var pg = new PostgreSqlBuilder("postgres:18").Build();
        await pg.StartAsync();
        await using var data = NpgsqlDataSource.Create(pg.GetConnectionString());
        await using var c = data.CreateCommand("select version()");
        output.WriteLine("RESULT|" + await c.ExecuteScalarAsync());
    }
}
