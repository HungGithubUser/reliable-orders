using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

// A pool of 10 and a semaphore, 30 handlers. Each handler writes in a transaction, works for 100 ms and writes again.
public class PoolTwo(ITestOutputHelper output)
{
    const int Handlers = 30, Timeout = 15;   // seconds, Npgsql's default

    [Fact]
    public async Task Second_connection_inside_the_transaction()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await pg.StartAsync();
        for (var run = 1; run <= 3; run++)
        {
            var two = await Run(pg.GetConnectionString(), $"two connections, limit 10, run {run}", 10, true);
            var one = await Run(pg.GetConnectionString(), $"one connection, limit 10, run {run}", 10, false);
            var half = await Run(pg.GetConnectionString(), $"two connections, limit 5, run {run}", 5, true);
            var nine = await Run(pg.GetConnectionString(), $"two connections, limit 9, run {run}", 9, true);
            Assert.True(two.Failed > 0);
            Assert.True(two.FirstDone >= Timeout - 0.5, "somebody finished before the timeout");
            Assert.All(two.Errors, e => Assert.Contains("connection pool has been exhausted", e));
            foreach (var good in new[] { one, half, nine }) { Assert.Equal(0, good.Failed); Assert.True(good.Last < Timeout - 5); }
        }
    }

    record Result(int Failed, double FirstDone, double Last, string[] Errors);

    async Task<Result> Run(string connection, string name, int limit, bool two)
    {
        await using var db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connection) { MaxPoolSize = 10, Timeout = Timeout }.ConnectionString);
        var warm = await Task.WhenAll(Enumerable.Range(0, 10).Select(async _ => await db.OpenConnectionAsync()));
        foreach (var c in warm) await c.DisposeAsync();
        await using (var table = db.CreateCommand("drop table if exists work; create table work (handler int, part int)")) await table.ExecuteNonQueryAsync();

        using var gate = new SemaphoreSlim(limit);
        var done = new ConcurrentQueue<double>();
        var failed = new ConcurrentQueue<(double At, string Error)>();
        var clock = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(n => Task.Run(async () =>
        {
            await gate.WaitAsync();
            try
            {
                await using var first = await db.OpenConnectionAsync();
                await using var tx = await first.BeginTransactionAsync();
                await Write(first, tx, n, 1);
                await Task.Delay(100);
                if (two)
                {
                    await using var second = await db.OpenConnectionAsync();   // the first one is still held
                    await Write(second, null, n, 2);
                }
                else await Write(first, tx, n, 2);
                await tx.CommitAsync();
                done.Enqueue(clock.Elapsed.TotalSeconds);
            }
            catch (Exception ex) { failed.Enqueue((clock.Elapsed.TotalSeconds, ex.Message)); }
            finally { gate.Release(); }
        })));
        var last = clock.Elapsed.TotalSeconds;
        await using var count = db.CreateCommand("select count(*) from work");
        output.WriteLine($"{name} = succeeded {done.Count}, failed {failed.Count}, first success at {(done.IsEmpty ? -1 : done.Min()):F1} s, failures at {string.Join(" ", failed.Select(f => f.At.ToString("F1")).Distinct())} s, all over after {last:F1} s, rows {await count.ExecuteScalarAsync()}");
        if (!failed.IsEmpty) output.WriteLine("   " + string.Join(" | ", failed.Select(f => f.Error).Distinct()));
        return new Result(failed.Count, done.IsEmpty ? double.MaxValue : done.Min(), last, failed.Select(f => f.Error).ToArray());
    }

    static async Task Write(NpgsqlConnection c, NpgsqlTransaction? tx, int handler, int part)
    {
        await using var cmd = new NpgsqlCommand("insert into work values ($1, $2)", c, tx);
        cmd.Parameters.Add(new NpgsqlParameter { Value = handler });
        cmd.Parameters.Add(new NpgsqlParameter { Value = part });
        await cmd.ExecuteNonQueryAsync();
    }
}
