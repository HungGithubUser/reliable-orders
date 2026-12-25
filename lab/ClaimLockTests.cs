using System.Data;
using System.Diagnostics;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;
using Xunit;
using Xunit.Abstractions;

public sealed class SqlServer : IAsyncLifetime
{
    public readonly MsSqlContainer Db = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
    public Task InitializeAsync() => Db.StartAsync();
    public Task DisposeAsync() => Db.DisposeAsync().AsTask();
}

// A relay claims a batch and keeps the transaction open while it publishes. What does it lock, and who waits?
public class ClaimLockTests(SqlServer server, ITestOutputHelper output) : IClassFixture<SqlServer>
{
    // the hint names the index, so the server cannot choose to read the whole table
    static string Claim(string index) => $"""
        SELECT TOP (100) Id, Type, Data
        FROM dbo.OutboxMessages WITH ({(index == "hint" ? "INDEX(IX_OutboxMessages_Waiting), " : "")}UPDLOCK, READPAST, ROWLOCK)
        WHERE ProcessedDate IS NULL
        ORDER BY OccurredOn;
        """;
    const string Insert = "INSERT INTO dbo.OutboxMessages (Id, OccurredOn, Type, Data) VALUES (NEWID(), SYSUTCDATETIME(), 'New', '{}');";

    public static IEnumerable<object[]> Cases() =>
        from c in new[] { (1000, 0), (3000, 0), (6000, 0), (10000, 0), (1000, 20000) }
        from index in new[] { "none", "filtered", "hint" }
        from run in Enumerable.Range(1, 5)
        select new object[] { c.Item1, c.Item2, index, run };

    async Task<SqlConnection> Open() { var c = new SqlConnection(server.Db.GetConnectionString()); await c.OpenAsync(); return c; }

    static async Task<int> Exec(SqlConnection c, string sql, int timeout = 60, SqlTransaction? tx = null)
    {
        await using var cmd = new SqlCommand(sql, c, tx) { CommandTimeout = timeout };
        return await cmd.ExecuteNonQueryAsync();
    }

    static async Task<List<string>> Rows(SqlConnection c, string sql, SqlTransaction? tx = null)
    {
        await using var cmd = new SqlCommand(sql, c, tx);
        await using var r = await cmd.ExecuteReaderAsync();
        var rows = new List<string>();
        while (await r.ReadAsync()) rows.Add(string.Join(" ", Enumerable.Range(0, r.FieldCount).Select(i => r.GetValue(i))));
        return rows;
    }

    static async Task<(string Result, long Ms)> TryInsert(SqlConnection c)
    {
        var t = Stopwatch.StartNew();
        try { await Exec(c, Insert, timeout: 5); return ("ok", t.ElapsedMilliseconds); }
        catch (SqlException e) when (e.Number == -2) { return ("TIMEOUT", t.ElapsedMilliseconds); }
    }

    [Theory, MemberData(nameof(Cases))]
    public async Task Claim_batch(int waiting, int processed, string index, int run)
    {
        await using var watch = await Open();
        if (run == 1) output.WriteLine((await Rows(watch, "SELECT CONCAT(CAST(SERVERPROPERTY('ProductVersion') AS varchar(50)), ' ', CAST(SERVERPROPERTY('Edition') AS varchar(80)))"))[0]);
        await Exec(watch, """
            DROP TABLE IF EXISTS dbo.OutboxMessages;
            CREATE TABLE dbo.OutboxMessages (Id uniqueidentifier NOT NULL, OccurredOn datetime2 NOT NULL, Type varchar(255) NOT NULL,
                Data varchar(max) NOT NULL, ProcessedDate datetime2 NULL, CONSTRAINT PK_OutboxMessages PRIMARY KEY (Id));
            """);
        if (index != "none") await Exec(watch, "CREATE INDEX IX_OutboxMessages_Waiting ON dbo.OutboxMessages (OccurredOn) WHERE ProcessedDate IS NULL;");
        await Exec(watch, $"""
            INSERT INTO dbo.OutboxMessages (Id, OccurredOn, Type, Data, ProcessedDate)
            SELECT NEWID(), DATEADD(ms, n, '2026-01-01'), 'OrderPlaced', REPLICATE('x', 300), IIF(n <= {processed}, '2026-01-02', NULL)
            FROM (SELECT TOP ({waiting + processed}) ROW_NUMBER() OVER (ORDER BY (SELECT 1)) n FROM sys.all_columns a CROSS JOIN sys.all_columns b) x;
            DBCC FREEPROCCACHE WITH NO_INFOMSGS;
            """);
        Assert.Equal(waiting.ToString(), (await Rows(watch, "SELECT COUNT(*) FROM dbo.OutboxMessages WHERE ProcessedDate IS NULL"))[0]);

        await using var b = await Open();
        var control = await TryInsert(b); // nobody holds a claim
        Assert.Equal("ok", control.Result);

        await using var a = await Open();
        var spid = a.ServerProcessId;
        var tx = (SqlTransaction)await a.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        var claimed = (await Rows(a, Claim(index), tx)).Count;

        var locks = await Rows(watch, $"SELECT resource_type, request_mode, request_status, COUNT(*) FROM sys.dm_tran_locks WHERE request_session_id = {spid} AND resource_type <> 'DATABASE' GROUP BY resource_type, request_mode, request_status ORDER BY 1, 2");
        var promoted = (await Rows(watch, "SELECT SUM(index_lock_promotion_attempt_count), SUM(index_lock_promotion_count) FROM sys.dm_db_index_operational_stats(DB_ID(), OBJECT_ID('dbo.OutboxMessages'), NULL, NULL)"))[0];
        var plan = (await Rows(watch, "SELECT CAST(p.query_plan AS nvarchar(max)) FROM sys.dm_exec_query_stats s CROSS APPLY sys.dm_exec_sql_text(s.sql_handle) t CROSS APPLY sys.dm_exec_query_plan(s.plan_handle) p WHERE t.text LIKE 'SELECT TOP (100) Id%'")).FirstOrDefault() ?? "";
        var ops = string.Join(" < ", Regex.Matches(plan, "PhysicalOp=\"([^\"]+)\"").Select(m => m.Groups[1].Value));

        // B inserts one new event while A's claim is open; a third connection looks at who waits for whom
        var inserting = TryInsert(b);
        await Task.Delay(1500);
        var wait = await Rows(watch, $"SELECT CONCAT('waits for ', wait_type, ', blocked by the claim: ', IIF(blocking_session_id = {spid}, 'yes', 'no')) FROM sys.dm_exec_requests WHERE session_id = {b.ServerProcessId} AND blocking_session_id <> 0");
        var insert = await inserting;

        // a second relay instance claims while A's claim is open
        await using var c2 = await Open();
        string second;
        await using (var tx2 = (SqlTransaction)await c2.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            try
            {
                await using var cmd = new SqlCommand(Claim(index), c2, tx2) { CommandTimeout = 5 };
                await using var r = await cmd.ExecuteReaderAsync();
                var n = 0; while (await r.ReadAsync()) n++;
                second = $"{n} rows";
            }
            catch (SqlException e) when (e.Number == -2) { second = "TIMEOUT"; }
        }

        await tx.RollbackAsync();
        var after = await TryInsert(b); // the claim is gone

        output.WriteLine($"SQL waiting={waiting} processed={processed} index={index} run={run} | claimed {claimed} | locks: {string.Join("; ", locks)} | escalation attempts/done: {promoted} | insert: {insert.Result} {insert.Ms} ms {string.Join(",", wait)} | second claim: {second} | insert before {control.Ms} ms, after {after.Result} {after.Ms} ms | plan: {ops}");
        Assert.Equal(100, claimed);
        Assert.Equal("ok", after.Result);
    }
}
