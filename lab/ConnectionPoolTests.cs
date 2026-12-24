using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// Npgsql connection pool exhaustion with parallel message handlers, on real PostgreSQL. Thirty handlers run at once
/// against a pool of ten; each needs the database briefly and also makes a slow call (an HTTP API, simulated with a delay).
/// What matters is whether the connection is held during the slow call.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class ConnectionPoolTests(Infrastructure infra, ITestOutputHelper output)
{
    const int Handlers = 30;
    const int PoolSize = 10;
    const int AcquireTimeoutSeconds = 3;
    static readonly TimeSpan SlowCall = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Holding_a_connection_across_a_slow_call_exhausts_the_pool()
    {
        await using var db = await WarmDataSourceAsync();
        var result = await RunAsync(async () =>
        {
            await using var conn = await db.OpenConnectionAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await Query(conn, tx);
            await Task.Delay(SlowCall);          // the slow call, inside the transaction
            await tx.CommitAsync();
        });

        output.WriteLine($"held across the call: {result}");
        Assert.Equal(PoolSize, result.Succeeded);                          // only the first ten got a connection
        Assert.Equal(Handlers - PoolSize, result.Failed);
        Assert.All(result.Errors, e => Assert.Contains("connection pool has been exhausted", e.Message));
        Assert.All(result.Errors, e => Assert.True(e is NpgsqlException { IsTransient: true }));  // a retry policy would retry them
    }

    [Fact]
    public async Task Making_the_slow_call_outside_the_connection_needs_no_bigger_pool()
    {
        await using var db = await WarmDataSourceAsync();
        var result = await RunAsync(async () =>
        {
            await Task.Delay(SlowCall);          // the slow call first, holding nothing
            await using var conn = await db.OpenConnectionAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await Query(conn, tx);
            await tx.CommitAsync();
        });

        output.WriteLine($"call outside the connection: {result}");
        Assert.Equal(Handlers, result.Succeeded);
    }

    [Fact]
    public async Task Limiting_concurrency_to_the_pool_size_avoids_errors_but_queues_the_work()
    {
        await using var db = await WarmDataSourceAsync();
        using var limit = new SemaphoreSlim(PoolSize);
        var result = await RunAsync(async () =>
        {
            await limit.WaitAsync();
            try
            {
                await using var conn = await db.OpenConnectionAsync();
                await using var tx = await conn.BeginTransactionAsync();
                await Query(conn, tx);
                await Task.Delay(SlowCall);
                await tx.CommitAsync();
            }
            finally { limit.Release(); }
        });

        output.WriteLine($"held across the call, concurrency limited to {PoolSize}: {result}");
        Assert.Equal(Handlers, result.Succeeded);
    }

    // Opens PoolSize physical connections and returns them to the pool, so the measured run only waits on the pool.
    // Cold connection setup in this Docker environment took over a second, and Timeout also bounds connection setup.
    async Task<NpgsqlDataSource> WarmDataSourceAsync()
    {
        var db = DataSource();
        for (var attempt = 1; ; attempt++)
        {
            var opens = Enumerable.Range(0, PoolSize).Select(async _ => { try { return await db.OpenConnectionAsync(); } catch (NpgsqlException) when (attempt < 10) { return null; } }).ToArray();
            var conns = await Task.WhenAll(opens);
            foreach (var c in conns) if (c is not null) await c.DisposeAsync();
            if (conns.All(c => c is not null)) return db;
        }
    }

    NpgsqlDataSource DataSource() => NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString)
    {
        MaxPoolSize = PoolSize,
        Timeout = AcquireTimeoutSeconds,     // how long OpenConnectionAsync waits for a free pooled connection
    }.ConnectionString);

    static async Task Query(NpgsqlConnection conn, NpgsqlTransaction tx)
    {
        await using var cmd = new NpgsqlCommand("select 1", conn, tx);
        await cmd.ExecuteScalarAsync();
    }

    static async Task<Result> RunAsync(Func<Task> handler)
    {
        var clock = Stopwatch.StartNew();
        var errors = new ConcurrentQueue<Exception>();
        var failedAt = new ConcurrentQueue<double>();
        var succeeded = 0;
        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            try { await handler(); Interlocked.Increment(ref succeeded); }
            catch (Exception ex) { errors.Enqueue(ex); failedAt.Enqueue(clock.Elapsed.TotalSeconds); }
        })));
        return new Result(succeeded, errors.Count, [.. errors], failedAt.DefaultIfEmpty().Min(), failedAt.DefaultIfEmpty().Max(), clock.Elapsed.TotalSeconds);
    }

    record Result(int Succeeded, int Failed, Exception[] Errors, double FirstFailureAt, double LastFailureAt, double TotalSeconds)
    {
        public override string ToString() =>
            $"{Succeeded} succeeded, {Failed} failed" +
            (Failed > 0 ? $" between {FirstFailureAt:F1} s and {LastFailureAt:F1} s ({Errors[0].GetType().Name}, inner {Errors[0].InnerException?.GetType().Name ?? "none"}: \"{Errors[0].Message}\")" : "") +
            $", all done after {TotalSeconds:F1} s";
    }
}
