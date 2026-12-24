using System.ComponentModel.DataAnnotations;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

public class Stock { public int Id { get; set; } public int Quantity { get; set; } }
public class Token { public int Id { get; set; } public int Quantity { get; set; } [Timestamp] public uint Version { get; set; } }
public class Shop(string cs) : DbContext
{
    public DbSet<Stock> Stock => Set<Stock>();
    public DbSet<Token> Tokens => Set<Token>();
    protected override void OnConfiguring(DbContextOptionsBuilder o) => o.UseNpgsql(cs);
    protected override void OnModelCreating(ModelBuilder m) { m.Entity<Stock>().ToTable("Stock"); m.Entity<Token>().ToTable("Token"); }
}

public class LockTests(ITestOutputHelper log, Pg pg) : IClassFixture<Pg>, IAsyncLifetime
{
    private string Cs = "";
    public static IEnumerable<object[]> Runs => Enumerable.Range(1, 5).Select(i => new object[] { i });
    public static IEnumerable<object[]> Update => from i in Enumerable.Range(1, 5) from c in new (string, int)[] { ("row not read before", 98), ("row read before in the same context", 99), ("row read before, tracker cleared", 98) } select new object[] { c.Item1, c.Item2, i };
    public static IEnumerable<object[]> Keys => from i in Enumerable.Range(1, 5) from c in new (int, bool)[] { (42, false), (43, true) } select new object[] { c.Item1, c.Item2, i };
    public async Task InitializeAsync()
    {
        Cs = await pg.NewDatabase();
        await Exec("create table \"Stock\"(\"Id\" int primary key, \"Quantity\" int not null); create table \"Token\"(\"Id\" int primary key, \"Quantity\" int not null); insert into \"Stock\" values (1,100); insert into \"Token\" values (1,100)");
    }
    public Task DisposeAsync() => Task.CompletedTask;
    private async Task<object?> Exec(string sql) { await using var c = new NpgsqlConnection(Cs); await c.OpenAsync(); await using var cmd = new NpgsqlCommand(sql, c); return await cmd.ExecuteScalarAsync(); }

    // One other handler takes a unit after this context first read the row and before it locks it. Right answer: 98.
    [Theory]
    [MemberData(nameof(Update))]
    public async Task For_update_without_token(string how, int expected, int run)
    {
        await using var db = new Shop(Cs);
        if (how != "row not read before") Assert.True((await db.Stock.SingleAsync(s => s.Id == 1)).Quantity > 0);
        await Exec("update \"Stock\" set \"Quantity\" = \"Quantity\" - 1 where \"Id\" = 1");
        if (how.EndsWith("cleared")) db.ChangeTracker.Clear();

        var id = 1;
        await using var tx = await db.Database.BeginTransactionAsync();
        var stock = (await db.Stock.FromSql($"""select * from "Stock" where "Id" = {id} for update""").ToListAsync()).Single();
        var seen = stock.Quantity;
        stock.Quantity -= 1;
        await db.SaveChangesAsync();
        await tx.CommitAsync();

        var left = (int)(await Exec("select \"Quantity\" from \"Stock\""))!;
        log.WriteLine($"RESULT run {run} {how}: quantity seen under the lock {seen}, final {left}, right answer 98");
        Assert.Equal(expected, left);
    }

    [Theory]
    [MemberData(nameof(Runs))]
    public async Task For_update_with_token_and_row_read_before_throws(int run)
    {
        await using var db = new Shop(Cs);
        await db.Tokens.SingleAsync(s => s.Id == 1);
        await Exec("update \"Token\" set \"Quantity\" = \"Quantity\" - 1 where \"Id\" = 1");
        var id = 1;
        await using var tx = await db.Database.BeginTransactionAsync();
        var row = (await db.Tokens.FromSql($"""select *, xmin from "Token" where "Id" = {id} for update""").ToListAsync()).Single();
        row.Quantity -= 1;
        var e = await Record.ExceptionAsync(() => db.SaveChangesAsync());
        log.WriteLine($"RESULT run {run} token: {e?.GetType().Name ?? "no exception"}");
        Assert.IsType<DbUpdateConcurrencyException>(e);
    }

    // A leader holds the session lock; an outbox relay asks for the transaction lock with the same number.
    [Theory]
    [MemberData(nameof(Keys))]
    public async Task Session_lock_blocks_transaction_lock_with_the_same_key(int relayKey, bool expected, int run)
    {
        await using var leader = new NpgsqlConnection(Cs + ";Pooling=false"); await leader.OpenAsync();
        await using (var c = new NpgsqlCommand("select pg_try_advisory_lock(42)", leader)) Assert.True((bool)(await c.ExecuteScalarAsync())!);
        await using var relay = new NpgsqlConnection(Cs); await relay.OpenAsync();
        await using var tx = await relay.BeginTransactionAsync();
        await using var ask = new NpgsqlCommand($"select pg_try_advisory_xact_lock({relayKey})", relay, tx);
        var got = (bool)(await ask.ExecuteScalarAsync())!;
        log.WriteLine($"RESULT run {run} leader holds 42, relay asks {relayKey}: {got}");
        Assert.Equal(expected, got);
    }
}
