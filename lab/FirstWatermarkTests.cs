using Npgsql;
using NpgsqlTypes;
using Xunit.Abstractions;

namespace PgClaims.Tests;

// An existing outbox gets a transaction id column, and a reader starts at (tx of the alter table, last published id).
// A transaction that already wrote something before the alter table inserts its outbox row after it.
[Collection(nameof(Postgres))]
public sealed class FirstWatermarkTests(Postgres postgres, ITestOutputHelper output)
{
    const string AddColumn = "alter table outbox add column tx xid8 not null default pg_current_xact_id()";
    // The corrected version: rows that are already there get 0, and the first watermark is (0, last published id).
    const string AddColumnZero = """
        alter table outbox add column tx xid8 not null default '0',
          alter column tx set default pg_current_xact_id();
        """;
    const string AddIndex = "create index on outbox (tx, id)";
    const string Reader = """
        select tx, id, type, payload from outbox
        where (tx, id) > (@lastTx, @lastId)
          and tx < pg_snapshot_xmin(pg_current_snapshot())
        order by tx, id
        limit 100;
        """;
    const string InsertOutbox = "insert into outbox (type, payload) values ('OrderPlaced', '{}') returning id";

    public static TheoryData<bool, int> Cases()
    {
        var data = new TheoryData<bool, int>();
        foreach (var zero in new[] { false, true })
            for (var run = 1; run <= 5; run++) data.Add(zero, run);
        return data;
    }

    [Theory, MemberData(nameof(Cases))]
    public async Task Writer_open_during_the_alter_table(bool zero, int run)
    {
        var cs = await PrepareAsync();
        await using var admin = await Sql.Open(cs);
        await using var writer = await Sql.Open(cs);

        await Sql.Execute(writer, "begin");
        await Sql.Execute(writer, "insert into orders default values");
        var writerTx = await CurrentTx(writer);

        await Sql.Execute(admin, zero ? AddColumnZero : AddColumn);
        await StillOpen(admin, writer.ProcessID, writerTx);
        await Sql.Execute(admin, AddIndex);

        var late = await Sql.Scalar<long>(writer, InsertOutbox);
        await Sql.Execute(writer, "commit");

        await FinishAsync("writer open", run, admin, writerTx, late, zero, expectRead: zero);
    }

    // The same under load: another transaction holds the outbox, so the alter table waits, and the insert queues behind it.
    [Theory, MemberData(nameof(Cases))]
    public async Task Writer_queued_behind_the_waiting_alter_table(bool zero, int run)
    {
        var cs = await PrepareAsync();
        await using var admin = await Sql.Open(cs);
        await using var control = await Sql.Open(cs);
        await using var holder = await Sql.Open(cs);
        await using var writer = await Sql.Open(cs);

        await Sql.Execute(writer, "begin");
        await Sql.Execute(writer, "insert into orders default values");
        var writerTx = await CurrentTx(writer);
        await Sql.Execute(holder, "begin");
        await Sql.Execute(holder, "lock table outbox in row exclusive mode");   // the lock any insert takes

        var alter = Sql.Execute(admin, zero ? AddColumnZero : AddColumn);
        await WaitsForLock(control, admin.ProcessID);
        output.WriteLine($"  alter table waits for its lock, backend_xid {await Sql.Scalar<string>(control, $"select coalesce(backend_xid::text, 'none') from pg_stat_activity where pid = {admin.ProcessID}")}");
        var insert = Sql.Scalar<long>(writer, InsertOutbox);
        await WaitsForLock(control, writer.ProcessID);
        output.WriteLine("  the outbox insert waits behind the alter table");

        await Sql.Execute(holder, "commit");
        await alter;
        var late = await insert;
        await Sql.Execute(writer, "commit");
        await Sql.Execute(admin, AddIndex);

        await FinishAsync("writer queued", run, admin, writerTx, late, zero, expectRead: zero);
    }

    // Control: the writer finishes before the alter table, and writers start again after it.
    [Theory, InlineData(1), InlineData(2), InlineData(3), InlineData(4), InlineData(5)]
    public async Task Writers_stopped_before_the_alter_table(int run)
    {
        var cs = await PrepareAsync();
        await using var admin = await Sql.Open(cs);
        await using var writer = await Sql.Open(cs);

        await Sql.Execute(writer, "begin");
        await Sql.Execute(writer, "insert into orders default values");
        var writerTx = await CurrentTx(writer);
        var late = await Sql.Scalar<long>(writer, InsertOutbox);
        await Sql.Execute(writer, "commit");

        await Sql.Execute(admin, AddColumn);
        await Sql.Execute(admin, AddIndex);

        await FinishAsync("writers stopped", run, admin, writerTx, late, zero: false, expectRead: true);
    }

    async Task FinishAsync(string name, int run, NpgsqlConnection conn, ulong writerTx, long writerRow, bool zero, bool expectRead)
    {
        // Ids 1 to 3 were in the table and published before the change. They all carry the id of the alter table, or 0.
        Assert.Equal(1L, await Sql.Scalar<long>(conn, "select count(distinct tx) from outbox where id <= 3"));
        var oldTx = await Sql.Scalar<ulong>(conn, "select tx from outbox where id = 3");
        var rowTx = await Sql.Scalar<ulong>(conn, $"select tx from outbox where id = {writerRow}");
        var next = await Sql.Scalar<long>(conn, InsertOutbox);    // a writer that starts after the change

        (ulong Tx, long Id) watermark = (oldTx, 3);
        var read = new List<long>();
        var pollsAfterNext = 0;
        for (var poll = 0; poll < 200 && pollsAfterNext < 5; poll++)
        {
            await using (var cmd = new NpgsqlCommand(Reader, conn))
            {
                cmd.Parameters.Add(new NpgsqlParameter("lastTx", NpgsqlDbType.Xid8) { Value = watermark.Tx });
                cmd.Parameters.AddWithValue("lastId", watermark.Id);
                await using var r = await cmd.ExecuteReaderAsync();
                while (await r.ReadAsync()) { watermark = (r.GetFieldValue<ulong>(0), r.GetInt64(1)); read.Add(watermark.Id); }
            }
            if (read.Contains(next)) pollsAfterNext++;
            await Task.Delay(50);
        }

        var inTable = await Sql.Scalar<long>(conn, $"select count(*) from outbox where id = {writerRow}");
        output.WriteLine($"RESULT | {name} | run {run} | writer tx {writerTx} | {(zero ? "default 0 first" : "default pg_current_xact_id()")} | old rows have tx {oldTx} | row {writerRow} has tx {rowTx}, in table {inTable} | first watermark ({oldTx}, 3) | reader read [{string.Join(", ", read)}] | row {writerRow} {(read.Contains(writerRow) ? "read" : "SKIPPED")}");
        Assert.Equal(1L, inTable);
        Assert.Equal(zero, oldTx == 0);
        Assert.Equal(zero, writerTx > oldTx);
        Assert.Equal(expectRead && !zero ? oldTx : writerTx, rowTx);
        Assert.Equal(expectRead ? [writerRow, next] : new[] { next }, read);
    }

    static Task<ulong> CurrentTx(NpgsqlConnection conn) => Sql.Scalar<ulong>(conn, "select pg_current_xact_id()");

    async Task StillOpen(NpgsqlConnection control, int pid, ulong tx)
    {
        var state = await Sql.Scalar<string>(control, $"select state || ', backend_xid ' || coalesce(backend_xid::text, 'none') from pg_stat_activity where pid = {pid}");
        output.WriteLine($"  the alter table is done, the writer is {state}");
        Assert.Equal($"idle in transaction, backend_xid {tx}", state);
    }

    static Task WaitsForLock(NpgsqlConnection control, int pid) =>
        Sql.WaitUntil(control, $"select coalesce((select wait_event_type = 'Lock' from pg_stat_activity where pid = {pid}), false)", $"session {pid} never waited for a lock");

    async Task<string> PrepareAsync()
    {
        var cs = await postgres.NewDatabaseAsync();
        await using var conn = await Sql.Open(cs);
        await Sql.Execute(conn, """
            create table orders (id bigint generated always as identity primary key);
            create table outbox (
                id           bigint generated always as identity primary key,
                type         text not null,
                payload      jsonb not null);
            insert into outbox (type, payload) values ('OrderPlaced', '{}'), ('OrderPlaced', '{}'), ('OrderPlaced', '{}');
            """);
        return cs;
    }
}
