using System.Collections.Concurrent;
using System.Diagnostics;
using Npgsql;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// Leader election for an outbox relay with a PostgreSQL session-level advisory lock (pg_try_advisory_lock), on real
/// PostgreSQL. Where the lock lives (which connection) decides whether it protects anything.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class AdvisoryLockLeaderTests(Infrastructure infra, ITestOutputHelper output)
{
    static async Task<bool> LockHeldAsync(NpgsqlDataSource observer, long key)
    {
        await using var cmd = observer.CreateCommand("select count(*) from pg_locks where locktype = 'advisory' and granted and objid = @k");
        cmd.Parameters.AddWithValue("k", (long)(uint)key);
        return (long)(await cmd.ExecuteScalarAsync())! > 0;
    }

    [Fact]
    public async Task A_lock_taken_on_a_pooled_connection_outlives_the_using_block()
    {
        var key = Random.Shared.Next(1, int.MaxValue);
        await using var pool = NpgsqlDataSource.Create(infra.PostgresConnectionString);
        await using var observer = NpgsqlDataSource.Create(infra.PostgresConnectionString + ";Application Name=observer");

        await using (var conn = await pool.OpenConnectionAsync())
        {
            await using var take = new NpgsqlCommand($"select pg_try_advisory_lock({key})", conn);
            Assert.True((bool)(await take.ExecuteScalarAsync())!);
        }                                                      // connection "closed": back in the pool
        var heldAfterDispose = await LockHeldAsync(observer, key);
        await Task.Delay(2000);
        var heldTwoSecondsLater = await LockHeldAsync(observer, key);

        await using (var conn = await pool.OpenConnectionAsync())   // the pool hands out the same physical connection
        await using (var cmd = new NpgsqlCommand("select 1", conn))
            await cmd.ExecuteScalarAsync();
        var heldAfterReuse = await LockHeldAsync(observer, key);

        output.WriteLine($"lock held after the using block: {heldAfterDispose}; 2 s later: {heldTwoSecondsLater}; after the pooled connection was reused: {heldAfterReuse}");
    }

    public enum Work { OnTheLockConnection, OnAPooledConnection }

    [Theory]
    [InlineData(Work.OnTheLockConnection)]
    [InlineData(Work.OnAPooledConnection)]
    public async Task Killing_the_leaders_lock_connection(Work work)
    {
        var key = Random.Shared.Next(1, int.MaxValue);
        var table = $"relay_{Guid.NewGuid():N}";
        await using var pool = NpgsqlDataSource.Create(infra.PostgresConnectionString);
        await using (var cmd = pool.CreateCommand($"create table {table} (instance text not null, at double precision not null)"))
            await cmd.ExecuteNonQueryAsync();

        var clock = Stopwatch.StartNew();
        var log = new ConcurrentQueue<string>();
        var leaderSince = new ConcurrentDictionary<string, double>();
        var lockPids = new ConcurrentDictionary<string, int>();
        using var stop = new CancellationTokenSource();

        // One relay instance: hold a dedicated connection, try the lock every 200 ms; once leader, "publish" every 50 ms.
        Task Relay(string name) => Task.Run(async () =>
        {
            try
            {
                await using var lockConn = await pool.OpenConnectionAsync();
                lockPids[name] = lockConn.ProcessID;
                while (!stop.IsCancellationRequested)
                {
                    await using var take = new NpgsqlCommand($"select pg_try_advisory_lock({key})", lockConn);
                    if ((bool)(await take.ExecuteScalarAsync())!) break;
                    await Task.Delay(200);
                }
                leaderSince[name] = clock.Elapsed.TotalSeconds;
                log.Enqueue($"{clock.Elapsed.TotalSeconds:F2}s {name} became leader");
                while (!stop.IsCancellationRequested)
                {
                    if (work == Work.OnTheLockConnection)
                    {
                        await using var insert = new NpgsqlCommand($"insert into {table} values (@i, @t)", lockConn);
                        insert.Parameters.AddWithValue("i", name); insert.Parameters.AddWithValue("t", clock.Elapsed.TotalSeconds);
                        await insert.ExecuteNonQueryAsync();
                    }
                    else
                    {
                        await using var conn = await pool.OpenConnectionAsync();
                        await using var insert = new NpgsqlCommand($"insert into {table} values (@i, @t)", conn);
                        insert.Parameters.AddWithValue("i", name); insert.Parameters.AddWithValue("t", clock.Elapsed.TotalSeconds);
                        await insert.ExecuteNonQueryAsync();
                    }
                    await Task.Delay(50);
                }
            }
            catch (Exception ex) when (!stop.IsCancellationRequested)
            {
                log.Enqueue($"{clock.Elapsed.TotalSeconds:F2}s {name} stopped: {ex.GetType().Name}: {ex.Message.Split('\n')[0]}");
            }
        });

        var a = Relay("A");
        while (!leaderSince.ContainsKey("A")) await Task.Delay(10);
        var b = Relay("B");
        await Task.Delay(1000);

        // The leader's lock connection dies (a failover, a proxy timeout, an idle-connection killer): simulated here.
        double killedAt;
        await using (var kill = pool.CreateCommand($"select pg_terminate_backend({lockPids["A"]})"))
        {
            killedAt = clock.Elapsed.TotalSeconds;
            await kill.ExecuteScalarAsync();
        }
        log.Enqueue($"{killedAt:F2}s A's lock connection terminated");
        await Task.Delay(3000);
        stop.Cancel();
        await Task.WhenAll(a, b);

        var rows = new List<(string Instance, double At)>();
        await using (var cmd = pool.CreateCommand($"select instance, at from {table} order by at"))
        await using (var r = await cmd.ExecuteReaderAsync())
            while (await r.ReadAsync()) rows.Add((r.GetString(0), r.GetDouble(1)));

        var bSince = leaderSince.GetValueOrDefault("B", double.NaN);
        var aAfterB = rows.Count(x => x.Instance == "A" && x.At >= bSince);
        var bRows = rows.Count(x => x.Instance == "B");
        foreach (var line in log) output.WriteLine("  " + line);
        output.WriteLine($"{work}: B became leader {bSince - killedAt:F2} s after the kill; rows written by A while B was leader: {aAfterB}; rows by B: {bRows}");

        Assert.False(double.IsNaN(bSince));                    // the lock was released with the dead session
        if (work == Work.OnTheLockConnection) Assert.Equal(0, aAfterB);
        else Assert.True(aAfterB > 0, "the old leader kept publishing alongside the new one");
    }
}
