using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// PostgreSQL as a job queue: eight workers claim jobs from one table, on real PostgreSQL. Each job takes 5 ms of work
/// inside the claiming transaction. Compares a naive select-then-update, FOR UPDATE, and FOR UPDATE SKIP LOCKED.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class PostgresQueueTests(Infrastructure infra, ITestOutputHelper output)
{
    const int Jobs = 400;
    const int Workers = 8;
    static readonly TimeSpan Work = TimeSpan.FromMilliseconds(5);

    public enum Claim { NaiveSelectThenUpdate, ForUpdate, ForUpdateSkipLocked }

    [Theory]
    [InlineData(Claim.NaiveSelectThenUpdate)]
    [InlineData(Claim.ForUpdate)]
    [InlineData(Claim.ForUpdateSkipLocked)]
    public async Task Eight_workers_claiming_jobs(Claim claim)
    {
        var table = $"jobs_{Guid.NewGuid():N}";
        await using var db = NpgsqlDataSource.Create(infra.PostgresConnectionString);
        await using (var cmd = db.CreateCommand($"create table {table} (id int primary key, done boolean not null default false); insert into {table} (id) select g from generate_series(1, {Jobs}) g;"))
            await cmd.ExecuteNonQueryAsync();

        // Open one connection per worker before timing: cold connection setup in this Docker environment takes over a
        // second and would let the first worker run alone.
        for (var attempt = 0; ; attempt++)
        {
            var conns = await Task.WhenAll(Enumerable.Range(0, Workers).Select(async _ => { try { return await db.OpenConnectionAsync(); } catch (NpgsqlException) when (attempt < 10) { return null; } }));
            foreach (var c in conns) if (c is not null) await c.DisposeAsync();
            if (conns.All(c => c is not null)) break;
        }

        var processed = new ConcurrentQueue<int>();
        var perWorker = new int[Workers];
        var emptyWhilePending = new ConcurrentQueue<long>();   // pending jobs at the moment a worker got "no job"
        var clock = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, Workers).Select(w => Task.Run(async () =>
        {
            while (true)
            {
                await using var conn = await db.OpenConnectionAsync();
                await using var tx = await conn.BeginTransactionAsync();
                var select = claim switch
                {
                    Claim.NaiveSelectThenUpdate => $"select id from {table} where not done order by id limit 1",
                    Claim.ForUpdate => $"select id from {table} where not done order by id limit 1 for update",
                    _ => $"select id from {table} where not done order by id limit 1 for update skip locked",
                };
                await using var pick = new NpgsqlCommand(select, conn, tx);
                var id = await pick.ExecuteScalarAsync();
                if (id is null)
                {
                    await tx.CommitAsync();
                    await using var left = new NpgsqlCommand($"select count(*) from {table} where not done", conn);
                    var pending = (long)(await left.ExecuteScalarAsync())!;
                    if (pending > 0) emptyWhilePending.Enqueue(pending);
                    return;                                   // the usual loop: no job means the queue is empty
                }

                await Task.Delay(Work);                       // the job itself, inside the transaction
                await using var mark = new NpgsqlCommand($"update {table} set done = true where id = @id", conn, tx);
                mark.Parameters.AddWithValue("id", (int)id);
                await mark.ExecuteNonQueryAsync();
                await tx.CommitAsync();
                processed.Enqueue((int)id);
                perWorker[w]++;
            }
        })));
        var seconds = clock.Elapsed.TotalSeconds;

        var executions = processed.Count;
        var distinct = processed.Distinct().Count();
        output.WriteLine($"{claim}: {executions} executions of {distinct} distinct jobs ({executions - distinct} duplicates) in {seconds:F2} s, {Jobs / seconds:F0} jobs/s; jobs per worker: {string.Join(",", perWorker)}; workers that got no job while jobs were pending: {emptyWhilePending.Count} (pending then: {string.Join(",", emptyWhilePending)})");
        Assert.Equal(Jobs, distinct);                         // every job ran at least once
        if (claim == Claim.NaiveSelectThenUpdate) Assert.True(executions > distinct, "workers ran the same job");
        else Assert.Equal(Jobs, executions);                  // exactly once
    }
}
