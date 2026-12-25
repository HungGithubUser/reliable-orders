using System.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit;
using Xunit.Abstractions;

namespace Orders.Tests;

// What Npgsql does when PostgreSQL stops answering: the server process is frozen with docker pause, so TCP connections stay
// open and nothing replies (a network partition, a hung VM, a stalled failover). Each test has its own container.
public sealed class FrozenDatabaseTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var conn = new NpgsqlConnection(_postgres.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("CREATE TABLE payments (id int PRIMARY KEY)", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    string Cs(string extra) => _postgres.GetConnectionString() + ";" + extra;

    static string Describe(Exception e) =>
        $"{e.GetType().Name}{(e is NpgsqlException n ? $" (IsTransient={n.IsTransient})" : "")}"
        + $"{(e.InnerException is { } i ? $", inner {i.GetType().Name}" : "")}: {e.Message.Split('\n')[0]}";

    async Task<long> CountAsync()
    {
        await using var conn = new NpgsqlConnection(Cs("Pooling=false"));
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT count(*) FROM payments", conn);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    [Theory]
    [InlineData("")]
    [InlineData("Cancellation Timeout=-1")]
    public async Task A_query_on_an_open_connection_with_the_default_command_timeout(string settings)
    {
        await using var conn = new NpgsqlConnection(Cs("Pooling=false;" + settings));
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT 1", conn);
        var defaultTimeout = cmd.CommandTimeout;

        await _postgres.PauseAsync();
        var clock = Stopwatch.StartNew();
        var e = await Record.ExceptionAsync(() => cmd.ExecuteScalarAsync());
        var seconds = clock.Elapsed.TotalSeconds;
        var stateAfter = conn.State;
        await _postgres.UnpauseAsync();

        output.WriteLine($"Query with {(settings == "" ? "defaults" : settings)}: default CommandTimeout = {defaultTimeout} s; query on a frozen server failed after {seconds:0.0} s with {(e is null ? "no exception" : Describe(e))}; connection state afterwards: {stateAfter}");
        Assert.NotNull(e);
        Assert.Equal(30, defaultTimeout);
        Assert.InRange(seconds, 58, 70); // Command Timeout + 2 x Timeout = 60 s
    }

    [Fact]
    public async Task Opening_a_connection_while_the_server_is_frozen()
    {
        await _postgres.PauseAsync();
        var clock = Stopwatch.StartNew();
        await using var conn = new NpgsqlConnection(Cs("Pooling=false;Timeout=5"));
        var e = await Record.ExceptionAsync(() => conn.OpenAsync());
        var seconds = clock.Elapsed.TotalSeconds;
        await _postgres.UnpauseAsync();
        output.WriteLine($"open with Timeout=5 on a frozen server: failed after {seconds:0.0} s with {(e is null ? "no exception" : Describe(e))}");
        Assert.NotNull(e);
    }

    [Theory]
    [InlineData("Command Timeout=3", 33)] // 3 + 2 x 15
    [InlineData("Command Timeout=3;Cancellation Timeout=-1", 33)]
    [InlineData("Command Timeout=3;Timeout=5", 13)]
    [InlineData("Command Timeout=3;GSS Encryption Mode=Disable", 18)] // one attempt less
    [InlineData("Command Timeout=3;SSL Mode=Disable", 18)]
    public async Task A_commit_that_times_out_can_still_commit(string settings, int expectedSeconds)
    {
        await using var conn = new NpgsqlConnection(Cs("Pooling=false;" + settings));
        await conn.OpenAsync();
        var tx = await conn.BeginTransactionAsync();
        await using (var insert = new NpgsqlCommand("INSERT INTO payments VALUES (1)", conn, tx))
            await insert.ExecuteNonQueryAsync();

        await _postgres.PauseAsync();
        var clock = Stopwatch.StartNew();
        var e = await Record.ExceptionAsync(() => tx.CommitAsync());
        var seconds = clock.Elapsed.TotalSeconds;
        var stateAfter = conn.State;
        await _postgres.UnpauseAsync();

        // The client has given up on the commit. Did the server commit it?
        long rows = -1;
        for (var i = 0; i < 20; i++)
        {
            try { rows = await CountAsync(); break; } catch { await Task.Delay(250); }
        }
        output.WriteLine($"COMMIT on a frozen server with {settings}: failed after {seconds:0.0} s with {(e is null ? "no exception" : Describe(e))}; connection state afterwards: {stateAfter}; rows in the table after the server came back: {rows}");
        Assert.NotNull(e);
        Assert.InRange(seconds, expectedSeconds - 2, expectedSeconds + 10);
        Assert.Equal(1, rows);
    }

    [Fact]
    public async Task A_pooled_connection_after_a_timeout_on_a_frozen_server()
    {
        var cs = Cs("Command Timeout=3;Maximum Pool Size=1");
        await using (var warm = new NpgsqlConnection(cs)) { await warm.OpenAsync(); }

        await _postgres.PauseAsync();
        Exception? first;
        double openSeconds;
        await using (var conn = new NpgsqlConnection(cs))
        {
            var openClock = Stopwatch.StartNew();
            await conn.OpenAsync();                                   // from the pool: no round trip, so this succeeds
            openSeconds = openClock.Elapsed.TotalSeconds;
            await using var cmd = new NpgsqlCommand("SELECT 1", conn);
            first = await Record.ExceptionAsync(() => cmd.ExecuteScalarAsync());
        }
        await _postgres.UnpauseAsync();

        var clock = Stopwatch.StartNew();
        Exception? second = null;
        try
        {
            await using var conn = new NpgsqlConnection(cs);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand("SELECT 1", conn);
            await cmd.ExecuteScalarAsync();
        }
        catch (Exception ex) { second = ex; }
        output.WriteLine($"pooled: during the freeze, Open succeeded in {openSeconds:0.000} s and the query failed with {(first is null ? "no exception" : Describe(first))}; "
            + $"after the server came back, the next Open+query {(second is null ? "worked" : "failed: " + Describe(second))} ({clock.Elapsed.TotalSeconds:0.0} s)");
        Assert.NotNull(first);
        Assert.Null(second);
    }
}
