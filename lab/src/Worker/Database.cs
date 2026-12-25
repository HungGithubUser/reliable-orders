using System.Text.Json;
using Npgsql;

namespace OrderEmails;

public record SavedEmail(long Id, Email Email, int Tries);
public record SavedOrder(long Id, long EmailId, string Customer, List<OrderLine> Lines, string Status)
{
    public string Reference => $"ML{Id:0000000000}";
}

/// All SQL of the worker, on one connection.
public class Database(NpgsqlConnection connection)
{
    public static async Task CreateTablesAsync(string database)
    {
        await using var connection = await OpenAsync(database);
        using var schema = new StreamReader(typeof(Database).Assembly.GetManifestResourceStream("schema.sql")!);
        await new Database(connection).ExecuteAsync(await schema.ReadToEndAsync());
    }

    public static async Task<NpgsqlConnection> OpenAsync(string database)
    {
        var connection = new NpgsqlConnection(database);
        await connection.OpenAsync();
        return connection;
    }

    /// Mail servers sometimes deliver twice. The second one changes nothing.
    public Task AddEmailAsync(Email email) => ExecuteAsync(
        "insert into emails (message_id, sender, subject, body) values ($1, $2, $3, $4) on conflict (message_id) do nothing",
        email.MessageId, email.From, email.Subject, email.Body);

    /// PostgreSQL gives this lock to one connection at a time and takes it back when that connection is gone.
    public async Task<bool> TryBecomeTheOnlyWorkerAsync()
    {
        await using var command = Command("select pg_try_advisory_lock(4711)");
        return (bool)(await command.ExecuteScalarAsync())!;
    }

    public async Task<SavedEmail?> NextNewEmailAsync()
    {
        await using var command = Command("select id, message_id, sender, subject, body, tries from emails where status = 'new' and next_try_at <= now() order by id limit 1");
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync()) return null;
        return new SavedEmail(row.GetInt64(0), new Email(row.GetString(1), row.GetString(2), row.GetString(3), row.GetString(4)), row.GetInt32(5));
    }

    public Task TryLaterAsync(long emailId, TimeSpan wait) =>
        ExecuteAsync("update emails set tries = tries + 1, next_try_at = now() + $2 where id = $1", emailId, wait);

    public Task GiveToPersonAsync(long emailId, string reason, string? answer) =>
        ExecuteAsync("update emails set status = 'person', reason = $2, model_answer = coalesce($3, model_answer) where id = $1", emailId, reason.Replace("\0", ""), (object?)answer ?? DBNull.Value);   // PostgreSQL text cannot hold \0

    /// The decision and its orders are saved together, before anything is sent.
    public async Task SaveOrdersAsync(long emailId, string customer, List<List<OrderLine>> orders, string answer)
    {
        await using var transaction = await connection.BeginTransactionAsync();
        await ExecuteAsync("update emails set status = 'entering', model_answer = $2 where id = $1", emailId, answer);
        for (var i = 0; i < orders.Count; i++)
            await ExecuteAsync("insert into orders (email_id, number, customer, lines) values ($1, $2, $3, $4::jsonb)", emailId, i + 1, customer, JsonSerializer.Serialize(orders[i]));
        await transaction.CommitAsync();
    }

    public async Task<List<SavedOrder>> OpenOrdersAsync()
    {
        await using var command = Command("select id, email_id, customer, lines::text, status from orders where status in ('waiting', 'sending') order by id");
        await using var row = await command.ExecuteReaderAsync();
        var orders = new List<SavedOrder>();
        while (await row.ReadAsync())
            orders.Add(new(row.GetInt64(0), row.GetInt64(1), row.GetString(2), JsonSerializer.Deserialize<List<OrderLine>>(row.GetString(3))!, row.GetString(4)));
        return orders;
    }

    public Task SetStatusAsync(SavedOrder order, string status) => ExecuteAsync("update orders set status = $2 where id = $1", order.Id, status);

    /// The order and its email change together. A stop in between would leave an email that no person sees.
    public Task RefuseAsync(SavedOrder order, string reason) => ExecuteAsync(
        "with refused as (update orders set status = 'refused' where id = $1) update emails set status = 'person', reason = concat_ws(' ', reason, $3::text) where id = $2",
        order.Id, order.EmailId, reason.Replace("\0", ""));

    public async Task SetEnteredAsync(SavedOrder order, string oldNumber)
    {
        await using var transaction = await connection.BeginTransactionAsync();
        await ExecuteAsync("update orders set status = 'entered', old_number = $2 where id = $1", order.Id, oldNumber);
        await ExecuteAsync("update emails set status = 'entered' where id = $1 and status = 'entering' and not exists (select 1 from orders where email_id = $1 and status <> 'entered')", order.EmailId);
        await transaction.CommitAsync();
    }

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        await using var command = Command(sql, values);
        await command.ExecuteNonQueryAsync();
    }

    private NpgsqlCommand Command(string sql, params object[] values)
    {
        var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values) command.Parameters.Add(new NpgsqlParameter { Value = value });
        return command;
    }
}
