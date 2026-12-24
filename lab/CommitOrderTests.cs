using Npgsql;

namespace Orders.Tests;

/// <summary>
/// Sequence numbers are handed out when a row is inserted, but rows become visible when their transaction commits.
/// A reader that remembers "the highest id I have seen" and asks for "id > that" can therefore skip a row for good.
/// These tests show the loss on real PostgreSQL, the transaction-id watermark that fixes it, and why the reliable-orders
/// relay (which asks for "not yet published" instead of "newer than") does not have the problem.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class CommitOrderTests(Infrastructure infra)
{
    [Fact]
    public async Task A_relay_that_remembers_the_highest_id_skips_a_row_that_committed_late()
    {
        var table = await CreateTableAsync();
        long watermark = 0;
        var published = new List<long>();

        await using var slow = await BeginAsync();
        var first = await InsertAsync(slow, table);           // gets id 1, but its transaction is still open
        await using (var fast = await BeginAsync())
        {
            await InsertAsync(fast, table);                    // gets id 2 and commits first
            await fast.Tx.CommitAsync();
        }

        foreach (var id in await ReadAsync($"select id from {table} where id > $1 order by id", watermark)) { published.Add(id); watermark = id; }
        await slow.Tx.CommitAsync();                           // id 1 becomes visible now, behind the watermark
        foreach (var id in await ReadAsync($"select id from {table} where id > $1 order by id", watermark)) { published.Add(id); watermark = id; }

        Assert.Equal([2], published);                          // id 1 is never published, and nothing reports an error
        Assert.Equal(1, first);
    }

    [Fact]
    public async Task A_watermark_on_transaction_id_and_snapshot_xmin_loses_nothing()
    {
        var table = await CreateTableAsync();
        (ulong Tx, long Id) watermark = (0, 0);
        var published = new List<long>();
        // Only rows from transactions older than every transaction still running: no new row can ever appear below that.
        var sql = $"""
            select tx::text::numeric, id from {table}
            where (tx::text::numeric, id) > ($1, $2) and tx < pg_snapshot_xmin(pg_current_snapshot())
            order by tx, id
            """;
        async Task Poll()
        {
            await using var cmd = infra.Db.CreateCommand(sql);
            cmd.Parameters.AddWithValue((decimal)watermark.Tx);
            cmd.Parameters.AddWithValue(watermark.Id);
            await using var r = await cmd.ExecuteReaderAsync();
            while (await r.ReadAsync()) { watermark = ((ulong)r.GetDecimal(0), r.GetInt64(1)); published.Add(watermark.Id); }
        }

        // The tricky interleaving: an OLDER transaction takes a HIGHER id and commits while a younger one is still open.
        await using var older = await BeginAsync();
        await using (var xid = new NpgsqlCommand("select pg_current_xact_id()", older.Conn, older.Tx)) await xid.ExecuteScalarAsync(); // older gets its xid first
        await using var younger = await BeginAsync();
        var low = await InsertAsync(younger, table);           // id 1, younger transaction, still open
        var high = await InsertAsync(older, table);            // id 2, older transaction
        await older.Tx.CommitAsync();

        await Poll();                                          // a plain "id > watermark" reader would publish 2 and lose 1 here
        await younger.Tx.CommitAsync();
        await Poll();

        Assert.Equal([high, low], published);                  // both published (in commit-safe order, not id order)
    }

    [Fact]
    public async Task The_xmin_filter_alone_is_not_enough_if_the_watermark_stays_on_the_id()
    {
        var table = await CreateTableAsync();
        long watermark = 0;
        var published = new List<long>();
        var sql = $"select id from {table} where id > $1 and tx < pg_snapshot_xmin(pg_current_snapshot()) order by id";

        await using var older = await BeginAsync();
        await using (var xid = new NpgsqlCommand("select pg_current_xact_id()", older.Conn, older.Tx)) await xid.ExecuteScalarAsync();
        await using var younger = await BeginAsync();
        await InsertAsync(younger, table);                     // id 1, younger transaction, still open
        await InsertAsync(older, table);                       // id 2, older transaction
        await older.Tx.CommitAsync();

        foreach (var id in await ReadAsync(sql, watermark)) { published.Add(id); watermark = id; }
        await younger.Tx.CommitAsync();
        foreach (var id in await ReadAsync(sql, watermark)) { published.Add(id); watermark = id; }

        Assert.Equal([2], published);                          // id 1 is lost again: order and remember by (tx, id), not by id
    }

    [Fact]
    public async Task Asking_for_unpublished_rows_instead_of_newer_rows_loses_nothing()
    {
        var table = await CreateTableAsync();
        var published = new List<long>();
        async Task Poll()
        {
            foreach (var id in await ReadAsync($"update {table} set published = true where id in (select id from {table} where not published order by id) returning id", 0L))
                published.Add(id);
        }

        await using var slow = await BeginAsync();
        await InsertAsync(slow, table);
        await using (var fast = await BeginAsync())
        {
            await InsertAsync(fast, table);
            await fast.Tx.CommitAsync();
        }
        await Poll();
        await slow.Tx.CommitAsync();
        await Poll();

        Assert.Equal([1, 2], published.Order());               // late rows are picked up on the next poll
    }

    [Fact]
    public async Task Two_appends_to_the_same_stream_cannot_commit_out_of_order()
    {
        // Why "unpublished rows" is enough for reliable-orders: rows can still commit out of id order, but only across
        // different orders. Two appends to the SAME order collide on unique (stream_id, version): the second blocks
        // until the first commits and then fails, so one order's events always commit in sequence.
        var stream = Guid.NewGuid();
        await using var a = await BeginAsync();
        await AppendAsync(a, stream, version: 1);
        await using var b = await BeginAsync();
        var blocked = AppendAsync(b, stream, version: 1);      // waits on a's uncommitted unique-index entry
        await Task.Delay(300);
        Assert.False(blocked.IsCompleted);
        await a.Tx.CommitAsync();
        var ex = await Assert.ThrowsAsync<PostgresException>(() => blocked);
        Assert.Equal(PostgresErrorCodes.UniqueViolation, ex.SqlState);
    }

    // --- helpers -------------------------------------------------------------------------------

    private sealed record Open(NpgsqlConnection Conn, NpgsqlTransaction Tx) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() { await Tx.DisposeAsync(); await Conn.DisposeAsync(); }
    }

    private async Task<Open> BeginAsync()
    {
        var conn = await infra.Db.OpenConnectionAsync();
        return new Open(conn, await conn.BeginTransactionAsync());
    }

    private async Task<string> CreateTableAsync()
    {
        var table = $"commit_order_{Guid.NewGuid():N}";
        await infra.ExecuteAsync($"""
            create table {table} (
                id        bigint generated always as identity primary key,
                tx        xid8    not null default pg_current_xact_id(),
                published boolean not null default false)
            """);
        return table;
    }

    private static async Task<long> InsertAsync(Open o, string table)
    {
        await using var cmd = new NpgsqlCommand($"insert into {table} default values returning id", o.Conn, o.Tx);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task AppendAsync(Open o, Guid stream, int version)
    {
        await using var cmd = new NpgsqlCommand("insert into events (stream_id, version, type, data) values ($1, $2, 'Test', '{}')", o.Conn, o.Tx);
        cmd.Parameters.AddWithValue(stream);
        cmd.Parameters.AddWithValue(version);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<List<long>> ReadAsync(string sql, long arg)
    {
        await using var cmd = infra.Db.CreateCommand(sql);
        if (sql.Contains("$1")) cmd.Parameters.AddWithValue(arg);
        var ids = new List<long>();
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync()) ids.Add(r.GetInt64(0));
        return ids;
    }
}
