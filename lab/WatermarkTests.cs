using System.Collections.Concurrent;
using Npgsql;
using NpgsqlTypes;
using Testcontainers.PostgreSql;
namespace Lab;

public sealed class WatermarkTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _pg = new PostgreSqlBuilder("postgres:17-alpine").WithCommand("-c", "max_connections=200", "-c", "fsync=on", "-c", "synchronous_commit=on").Build();
    public Task InitializeAsync() => _pg.StartAsync();
    public Task DisposeAsync() => _pg.DisposeAsync().AsTask();

    // Reader uses the published SQL with a typed xid8 parameter, against 24 writers with random pauses and rollbacks.
    public enum First { Write, RowLock, AdvisoryLock }
    [Theory] [InlineData(First.Write, 24)] [InlineData(First.RowLock, 24)] [InlineData(First.AdvisoryLock, 24)] [InlineData(First.RowLock, 4)]
    public async Task Concurrent_writers(First first, int writerCount)
    {
        var cs = _pg.GetConnectionString() + ";Maximum Pool Size=60";
        await Sql.Run(cs, """
            create table entity(id int primary key, version int not null default 0);
            insert into entity select g, 0 from generate_series(1, 10) g;
            create table other(id bigserial primary key, x int);
            create table outbox(id bigint generated always as identity primary key, type text not null, payload text not null);
            alter table outbox add column tx xid8 not null default pg_current_xact_id();
            create index on outbox (tx, id);
            """);
        await using var db = NpgsqlDataSource.Create(cs);
        var naive = new HashSet<long>(); var safe = new List<(ulong Tx, long Id, string Payload)>();
        var until = DateTime.UtcNow.AddSeconds(60); var writersDone = false;
        var writers = Enumerable.Range(0, writerCount).Select(n => Task.Run(async () =>
        {
            var rnd = new Random(n * 7919 + Environment.TickCount);
            while (DateTime.UtcNow < until)
            {
                var e = rnd.Next(1, 11);
                await using var c = await db.OpenConnectionAsync(); await using var tx = await c.BeginTransactionAsync();
                async Task<object?> X(string q) { await using var k = new NpgsqlCommand(q, c, tx); return await k.ExecuteScalarAsync(); }
                if (first == First.AdvisoryLock) await X($"select pg_advisory_xact_lock(7, {e})");
                if (first == First.Write) { await X("insert into other(x) values (1)"); await Task.Delay(rnd.Next(0, 15)); }
                var v = (int)(await X($"select version from entity where id = {e} for update"))! + 1;
                await X("insert into other(x) values (1)");
                await Task.Delay(rnd.Next(0, 10));
                await X($"update entity set version = {v} where id = {e}");
                await X($"insert into outbox(type, payload) values ('t', '{e}:{v}')");
                await Task.Delay(rnd.Next(0, 20));
                if (rnd.Next(20) == 0) await tx.RollbackAsync(); else await tx.CommitAsync();
            }
        })).ToArray();
        ulong lastTx = 0; long lastId = 0, naiveLast = 0;
        async Task<int> Safe()
        {
            await using var cmd = db.CreateCommand("select tx, id, type, payload from outbox where (tx, id) > (@lastTx, @lastId) and tx < pg_snapshot_xmin(pg_current_snapshot()) order by tx, id limit 100");
            cmd.Parameters.Add(new NpgsqlParameter("lastTx", NpgsqlDbType.Xid8) { Value = lastTx }); cmd.Parameters.AddWithValue("lastId", lastId);
            await using var r = await cmd.ExecuteReaderAsync(); var n = 0;
            while (await r.ReadAsync()) { lastTx = r.GetFieldValue<ulong>(0); lastId = r.GetInt64(1); safe.Add((lastTx, lastId, r.GetString(3))); n++; }
            return n;
        }
        async Task<int> Naive()
        {
            await using var cmd = db.CreateCommand($"select id from outbox where id > {naiveLast} order by id limit 100");
            await using var r = await cmd.ExecuteReaderAsync(); var n = 0;
            while (await r.ReadAsync()) { naiveLast = r.GetInt64(0); naive.Add(naiveLast); n++; }
            return n;
        }
        var a = Task.Run(async () => { while (true) { var d = Volatile.Read(ref writersDone); if (await Safe() == 0) { if (d) return; await Task.Delay(5); } } });
        var b = Task.Run(async () => { while (true) { var d = Volatile.Read(ref writersDone); if (await Naive() == 0) { if (d) return; await Task.Delay(5); } } });
        var waitingWithId = 0L;
        while (!Task.WhenAll(writers).IsCompleted) { waitingWithId += (long)(await Sql.Run(cs, "select count(*) from pg_stat_activity where wait_event_type = 'Lock' and backend_xid is not null and query like 'select version%'"))!; await Task.Delay(50); }
        await Task.WhenAll(writers); Volatile.Write(ref writersDone, true); await Task.WhenAll(a, b);
        var total = Convert.ToInt32(await Sql.Run(cs, "select count(*) from outbox"));
        var seen = new Dictionary<string, int>(); var outOfOrder = 0;
        foreach (var (_, _, p) in safe) { var x = p.Split(':'); var v = int.Parse(x[1]); if (seen.TryGetValue(x[0], out var was) && v < was) outOfOrder++; else seen[x[0]] = v; }
        output.WriteLine($"RESULT watermark first={first} writers={writerCount}: rows {total}, published SQL read {safe.Count} (distinct {safe.Select(s => s.Id).Distinct().Count()}), 'id > last' missed {total - naive.Count}, out of order within an entity {outOfOrder}, sampled sessions waiting for the row lock that already had a transaction id {waitingWithId}");
        await Sql.Run(cs, "analyze outbox");
        foreach (var l in await Sql.Rows(cs, $"explain select tx, id, type, payload from outbox where (tx, id) > ('{safe[safe.Count / 2].Tx}'::xid8, 1) and tx < pg_snapshot_xmin(pg_current_snapshot()) order by tx, id limit 100")) output.WriteLine("  " + l);
        Assert.Equal(total, safe.Count); Assert.Equal(total, safe.Select(s => s.Id).Distinct().Count());
        if (first == First.AdvisoryLock) Assert.Equal(0, outOfOrder);
    }
}
