using Npgsql;

namespace Orders.Tests;

/// <summary>
/// What Npgsql's <see cref="NpgsqlException.IsTransient"/> says for the failures a .NET service actually meets, on real
/// PostgreSQL, and the two traps around retrying: a failed statement aborts the whole transaction, so only the whole
/// transaction can be retried, and a retry whose first attempt may have committed needs an idempotency key.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class TransientErrorTests(Infrastructure infra, Xunit.Abstractions.ITestOutputHelper output)
{
    [Fact]
    public async Task A_deadlock_is_transient_but_retrying_the_statement_in_the_same_transaction_is_not()
    {
        var table = await CreateTableAsync();
        await ExecuteAsync($"insert into {table} (id, qty) values (1, 0), (2, 0)");

        await using var a = await OpenAsync();
        await using var b = await OpenAsync();
        await using var txA = await a.BeginTransactionAsync();
        await using var txB = await b.BeginTransactionAsync();
        await ExecuteAsync(a, $"update {table} set qty = qty + 1 where id = 1");
        await ExecuteAsync(b, $"update {table} set qty = qty + 1 where id = 2");

        // Each now waits for the row the other holds; PostgreSQL aborts one of them after deadlock_timeout (1 s).
        var aTask = ExecuteAsync(a, $"update {table} set qty = qty + 1 where id = 2");
        var bTask = ExecuteAsync(b, $"update {table} set qty = qty + 1 where id = 1");
        var results = await Task.WhenAll(Capture(aTask), Capture(bTask));

        var deadlock = Assert.Single(results, e => e is not null) as PostgresException;
        Assert.NotNull(deadlock);
        Assert.Equal(PostgresErrorCodes.DeadlockDetected, deadlock.SqlState); // 40P01
        Assert.True(deadlock.IsTransient);

        // The tempting fix, a Polly retry around the failed command, fails differently and is not transient:
        var victim = results[0] is not null ? a : b;
        var retry = await Assert.ThrowsAsync<PostgresException>(() =>
            ExecuteAsync(victim, $"update {table} set qty = qty + 1 where id = 1"));
        Assert.Equal(PostgresErrorCodes.InFailedSqlTransaction, retry.SqlState); // 25P02: current transaction is aborted
        Assert.False(retry.IsTransient);
    }

    [Fact]
    public async Task A_serialization_failure_is_transient()
    {
        var table = await CreateTableAsync();
        await using var a = await OpenAsync();
        await using var b = await OpenAsync();
        await using var txA = await a.BeginTransactionAsync(System.Data.IsolationLevel.Serializable);
        await using var txB = await b.BeginTransactionAsync(System.Data.IsolationLevel.Serializable);

        // Write skew: both read the same set, both insert based on it. One of them cannot be serialized.
        await ExecuteAsync(a, $"select count(*) from {table}");
        await ExecuteAsync(b, $"select count(*) from {table}");
        await ExecuteAsync(a, $"insert into {table} (id, qty) values (10, 1)");
        await ExecuteAsync(b, $"insert into {table} (id, qty) values (11, 1)");
        await txA.CommitAsync();

        var e = await Assert.ThrowsAsync<PostgresException>(() => txB.CommitAsync());
        Assert.Equal(PostgresErrorCodes.SerializationFailure, e.SqlState); // 40001
        Assert.True(e.IsTransient);
    }

    [Fact]
    public async Task A_unique_violation_is_not_transient()
    {
        var table = await CreateTableAsync();
        await ExecuteAsync($"insert into {table} (id, qty) values (1, 0)");

        var e = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync($"insert into {table} (id, qty) values (1, 0)"));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, e.SqlState); // 23505
        Assert.False(e.IsTransient);
    }

    [Fact]
    public async Task A_server_statement_timeout_is_not_transient_but_a_client_command_timeout_is()
    {
        await using var server = await OpenAsync();
        await ExecuteAsync(server, "set statement_timeout = '200ms'");
        var serverTimeout = await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(server, "select pg_sleep(2)"));
        Assert.Equal(PostgresErrorCodes.QueryCanceled, serverTimeout.SqlState); // 57014
        Assert.False(serverTimeout.IsTransient);

        await using var client = await OpenAsync();
        await using var command = new NpgsqlCommand("select pg_sleep(5)", client) { CommandTimeout = 1 };
        var clientTimeout = await Assert.ThrowsAsync<NpgsqlException>(() => command.ExecuteNonQueryAsync());
        Assert.IsType<TimeoutException>(clientTimeout.InnerException);
        Assert.True(clientTimeout.IsTransient);
    }

    [Fact]
    public async Task A_connection_killed_mid_transaction_is_transient_and_its_work_is_rolled_back()
    {
        var table = await CreateTableAsync();
        await using var victim = await OpenAsync();
        await using var tx = await victim.BeginTransactionAsync();
        await ExecuteAsync(victim, $"insert into {table} (id, qty) values (1, 1)");

        await ExecuteAsync($"select pg_terminate_backend({victim.ProcessID})"); // a failover, a restart, an idle-timeout

        var e = await Assert.ThrowsAnyAsync<NpgsqlException>(() => ExecuteAsync(victim, $"insert into {table} (id, qty) values (2, 1)"));
        output.WriteLine($"killed connection: {e.GetType().Name} {(e as PostgresException)?.SqlState} inner={e.InnerException?.GetType().Name}");
        Assert.True(e.IsTransient);
        Assert.Equal(0L, await ScalarAsync($"select count(*) from {table}")); // nothing committed: retrying the whole transaction is safe
    }

    [Fact]
    public async Task A_retry_after_an_unknown_commit_is_safe_when_the_insert_is_keyed()
    {
        // If the connection breaks while COMMIT is in flight, the client cannot know whether it committed.
        // Simulated here by running the same transaction twice; with a key chosen by the caller the second attempt is a no-op.
        var table = await CreateTableAsync();
        const int orderId = 42;

        for (var attempt = 1; attempt <= 2; attempt++)
            await ExecuteAsync($"insert into {table} (id, qty) values ({orderId}, 1) on conflict (id) do nothing");

        Assert.Equal(1L, await ScalarAsync($"select count(*) from {table}"));
    }

    static async Task<Exception?> Capture(Task task)
    {
        try { await task; return null; }
        catch (Exception e) { return e; }
    }

    async Task<string> CreateTableAsync()
    {
        var table = $"transient_{Guid.NewGuid():N}";
        await ExecuteAsync($"create table {table} (id int primary key, qty int not null)");
        return table;
    }

    async Task<NpgsqlConnection> OpenAsync()
    {
        var connection = new NpgsqlConnection(infra.PostgresConnectionString);
        await connection.OpenAsync();
        return connection;
    }

    async Task ExecuteAsync(string sql)
    {
        await using var connection = await OpenAsync();
        await ExecuteAsync(connection, sql);
    }

    static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    async Task<long> ScalarAsync(string sql)
    {
        await using var connection = await OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }
}
