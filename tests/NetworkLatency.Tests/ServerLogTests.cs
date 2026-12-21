using Microsoft.EntityFrameworkCore;
using Npgsql;
using Xunit.Abstractions;
using static NetworkLatency.Tests.RoundTripTests;

namespace NetworkLatency.Tests;

// The evidence behind the round-trip counts: what PostgreSQL logged (log_statement=all) for the scenarios whose count
// is not obvious. No latency here; this only shows which statements arrive.
[Collection("toxiproxy")]
public sealed class ServerLogTests(ToxiproxyFixture fx, ITestOutputHelper output)
{
    async Task<List<string>> Trace(string title, Func<string, Task> run, bool print = true)
    {
        var app = "trace-" + Guid.NewGuid().ToString("N")[..8];
        await run(fx.ProxiedConnectionString + ";Application Name=" + app);
        var lines = await fx.ServerLogAsync(app);
        output.WriteLine($"--- {title}: {lines.Count} statements logged");
        if (print) foreach (var l in lines) output.WriteLine("    " + (l.Length > 110 ? l[..110] + (l.EndsWith(" [...]") ? " [...]" : "...") : l));
        return lines;
    }

    [Fact]
    public async Task What_the_server_receives()
    {
        await fx.SetLatencyAsync(0);
        await using (var seed = new ShopDb(fx.DirectConnectionString)) await seed.Database.EnsureCreatedAsync();

        await Trace("open the first connection of a new pool, then SELECT 1", async cs =>
        {
            await using var c = new NpgsqlConnection(cs);
            await c.OpenAsync();
            await new NpgsqlCommand("select 1", c).ExecuteScalarAsync();
        });

        var one = await Trace("EF: SaveChanges, 1 new row", async cs =>
        {
            await using var db = new ShopDb(cs);
            db.Add(new Order { Id = Guid.NewGuid(), Customer = "c" });
            await db.SaveChangesAsync();
        });

        var outbox = await Trace("EF: SaveChanges, order + outbox row", async cs =>
        {
            await using var db = new ShopDb(cs);
            db.Add(new Order { Id = Guid.NewGuid(), Customer = "c" });
            db.Add(new OutboxMessage { Id = Guid.NewGuid(), Type = "OrderPlaced", Payload = "{}" });
            await db.SaveChangesAsync();
        });

        var hundred = await Trace("EF: SaveChanges, 100 new rows", async cs =>
        {
            await using var db = new ShopDb(cs);
            for (var i = 0; i < 100; i++) db.Add(new Order { Id = Guid.NewGuid(), Customer = "c" });
            await db.SaveChangesAsync();
        }, print: false);
        output.WriteLine($"    first: {hundred.First()} / inserts: {hundred.Count(l => l.Contains("INSERT"))} / last: {hundred.Last()}");

        var tx = await Trace("EF: BeginTransaction + 2 x SaveChanges (1 row each) + Commit", async cs =>
        {
            await using var db = new ShopDb(cs);
            await using var t = await db.Database.BeginTransactionAsync();
            db.Add(new Order { Id = Guid.NewGuid(), Customer = "c" });
            await db.SaveChangesAsync();
            db.Add(new OutboxMessage { Id = Guid.NewGuid(), Type = "OrderPlaced", Payload = "{}" });
            await db.SaveChangesAsync();
            await t.CommitAsync();
        });

        var noSavepoints = await Trace("EF: same, with AutoSavepointsEnabled = false", async cs =>
        {
            await using var db = new ShopDb(cs);
            db.Database.AutoSavepointsEnabled = false;
            await using var t = await db.Database.BeginTransactionAsync();
            db.Add(new Order { Id = Guid.NewGuid(), Customer = "c" });
            await db.SaveChangesAsync();
            db.Add(new OutboxMessage { Id = Guid.NewGuid(), Type = "OrderPlaced", Payload = "{}" });
            await db.SaveChangesAsync();
            await t.CommitAsync();
        });

        var strategy = await Trace("EF + EnableRetryOnFailure: ExecuteInTransactionAsync(order + outbox row)", async cs =>
        {
            await using var db = new ShopDb(cs, retry: true);
            var order = new Order { Id = Guid.NewGuid(), Customer = "c" };
            await db.Database.CreateExecutionStrategy().ExecuteInTransactionAsync(
                async ct =>
                {
                    db.Add(order);
                    db.Add(new OutboxMessage { Id = Guid.NewGuid(), Type = "OrderPlaced", Payload = "{}" });
                    await db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct);
                },
                ct => db.Orders.AsNoTracking().AnyAsync(o => o.Id == order.Id, ct));
        });

        // Skip the statements of the connection open; they differ per scenario only in what follows.
        static int Count(List<string> l, string word) => l.Count(x => x.Contains(word, StringComparison.OrdinalIgnoreCase));
        Assert.Equal(0, Count(one, "BEGIN"));
        Assert.Equal(1, Count(outbox, "statement: COMMIT"));
        Assert.Equal(100, Count(hundred, "INSERT"));
        Assert.Equal(2, Count(tx, "RELEASE SAVEPOINT"));
        Assert.Equal(0, Count(noSavepoints, "SAVEPOINT"));
        Assert.Equal(1, Count(strategy, "RELEASE SAVEPOINT"));
    }
}
