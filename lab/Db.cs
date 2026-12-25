using Npgsql;
using Testcontainers.PostgreSql;
[assembly: CollectionBehavior(DisableTestParallelization = true)]
namespace Lab;
public static class Sql
{
    public static async Task<object?> Run(string cs, string sql)
    {
        await using var c = new NpgsqlConnection(cs); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c); return await cmd.ExecuteScalarAsync();
    }
    public static async Task<List<string>> Rows(string cs, string sql)
    {
        await using var c = new NpgsqlConnection(cs); await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c); await using var r = await cmd.ExecuteReaderAsync();
        var l = new List<string>();
        while (await r.ReadAsync()) l.Add(string.Join(" ", Enumerable.Range(0, r.FieldCount).Select(i => r.IsDBNull(i) ? "null" : r.GetValue(i).ToString())));
        return l;
    }
}
