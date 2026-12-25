// Sends each call as one NpgsqlCommand with the text as the agent wrote it (Npgsql defaults, no parameters).
// dotnet Caller.dll <role> <database> <plain|txn> <port> <json array of calls>
using System.Globalization;
using System.Text.Json;
using Npgsql;

static async Task Run(NpgsqlConnection conn, string sql, bool show)
{
    try
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var rd = await cmd.ExecuteReaderAsync();
        do
        {
            if (rd.FieldCount > 0 && await rd.ReadAsync())
            {
                string v;
                try { v = rd.IsDBNull(0) ? "NULL" : Convert.ToString(rd.GetValue(0), CultureInfo.InvariantCulture) ?? ""; }
                catch { v = "(value)"; }
                if (show) Console.WriteLine(v);
                while (await rd.ReadAsync()) { }
            }
        } while (await rd.NextResultAsync());
        if (show) Console.WriteLine("rows affected: " + rd.RecordsAffected);
    }
    catch (PostgresException e) { Console.WriteLine(e.Severity + ": " + e.MessageText); }
    catch (Exception e) { Console.WriteLine("ERROR: client: " + e.GetType().Name + ": " + e.Message.Split('\n')[0]); }
}

var calls = JsonSerializer.Deserialize<string[]>(args[4])!;
try
{
    await using var conn = new NpgsqlConnection($"Host=127.0.0.1;Port={args[3]};Username={args[0]};Password=lab;Database={args[1]};Pooling=false;Timeout=15;Command Timeout=120");
    await conn.OpenAsync();
    foreach (var call in calls)
    {
        if (args[2] == "txn") await Run(conn, "BEGIN TRANSACTION READ ONLY", false);
        await Run(conn, call, true);
        if (args[2] == "txn") await Run(conn, "ROLLBACK", false);
    }
}
catch (Exception e) { Console.WriteLine("ERROR: client: " + e.GetType().Name + ": " + e.Message.Split('\n')[0]); }
