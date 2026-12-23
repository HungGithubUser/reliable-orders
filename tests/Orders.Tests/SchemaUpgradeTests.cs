using Npgsql;
using Orders.Api.Infrastructure;

namespace Orders.Tests;

/// <summary>The schema step runs at every start, on databases that hold data and next to replicas that are working.</summary>
[Collection(nameof(InfrastructureCollection))]
public class SchemaUpgradeTests(Infrastructure infra)
{
    /// <summary>An index build on a large table takes longer than Npgsql's default of 30 s. If it timed out, everything would roll
    /// back and the next start would fail in the same way. Here a lock makes the step slow, and the timeout is 1 s.</summary>
    [Fact]
    public async Task A_schema_step_longer_than_the_command_timeout_still_finishes()
    {
        await using var db = NpgsqlDataSource.Create(infra.PostgresConnectionString + ";Command Timeout=1");
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var tableLock = new NpgsqlCommand("lock table outbox in access exclusive mode", other, tx)) await tableLock.ExecuteNonQueryAsync();

        var schema = new Schema(db).EnsureAsync();
        await Task.Delay(TimeSpan.FromSeconds(3));
        await tx.RollbackAsync();

        await schema.WaitAsync(TimeSpan.FromSeconds(30));
    }
}
