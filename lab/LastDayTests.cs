using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

// The C# form of "the last day is missing from the report".
public class Sale
{
    public int Id { get; set; }
    public DateTime SoldAt { get; set; }
    public decimal Total { get; set; }
}

public class SalesDb(DbContextOptions<SalesDb> o) : DbContext(o)
{
    public DbSet<Sale> Sales => Set<Sale>();
}

public class LastDayTests(ITestOutputHelper output)
{
    [Fact]
    public async Task March_report()
    {
        await using var pg = new PostgreSqlBuilder("postgres:18").Build();
        await pg.StartAsync();
        await using var data = NpgsqlDataSource.Create(pg.GetConnectionString());
        await using var db = new SalesDb(new DbContextOptionsBuilder<SalesDb>().UseNpgsql(data).Options);
        await db.Database.EnsureCreatedAsync();

        var zone = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        DateTime Shop(int month, int day, int h, int m) => TimeZoneInfo.ConvertTimeToUtc(new DateTime(2026, month, day, h, m, 0), zone);
        db.AddRange(
            new Sale { SoldAt = Shop(2, 28, 23, 30), Total = 1000 },  // February
            new Sale { SoldAt = Shop(3, 1, 0, 30), Total = 1 },
            new Sale { SoldAt = Shop(3, 30, 12, 0), Total = 10 },
            new Sale { SoldAt = Shop(3, 31, 9, 0), Total = 20 },      // last day
            new Sale { SoldAt = Shop(3, 31, 23, 30), Total = 40 },    // last day, late
            new Sale { SoldAt = Shop(4, 1, 0, 30), Total = 2000 });   // April in the shop, still 31 March in UTC
        await db.SaveChangesAsync();

        var firstDay = new DateOnly(2026, 3, 1);
        var lastDay = new DateOnly(2026, 3, 31);

        var from = StartOf(firstDay, zone);
        var to = StartOf(lastDay, zone);
        var wrong = await db.Sales.Where(s => s.SoldAt >= from && s.SoldAt <= to).SumAsync(s => s.Total);

        var end = StartOf(lastDay.AddDays(1), zone);
        var right = await db.Sales.Where(s => s.SoldAt >= from && s.SoldAt < end).SumAsync(s => s.Total);

        output.WriteLine($"RESULT|last day|expected 71|wrong {wrong}|right {right}");
        Assert.Equal(11, wrong);
        Assert.Equal(71, right);
    }

    static DateTime StartOf(DateOnly day, TimeZoneInfo zone) =>
        TimeZoneInfo.ConvertTimeToUtc(day.ToDateTime(TimeOnly.MinValue), zone);
}
