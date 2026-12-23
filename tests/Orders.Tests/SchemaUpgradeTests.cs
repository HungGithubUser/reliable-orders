using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.ReadModel;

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

    /// <summary>Older versions did not record a skipped message as processed.</summary>
    [Fact]
    public async Task A_message_skipped_before_the_upgrade_is_not_applied_when_it_is_delivered_again()
    {
        Guid order = Guid.NewGuid(), skipped = Guid.NewGuid();
        await infra.ExecuteAsync("""
            insert into dead_letters (message_id, type, payload, error, resolved_at, resolution)
            values ($1, 'OrderPlaced', '{}', 'boom', now() - interval '2 days', 'skipped')
            """, skipped);

        await new Schema(infra.Db).EnsureAsync();

        var projector = new OrderSummaryProjector(infra.Db);
        var payload = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow));
        Assert.False(await projector.HandleAsync(skipped, nameof(OrderPlaced), payload, default));
        Assert.Null(await projector.GetAsync(order, default));
    }

    /// <summary>Skipping a parked message locks dead_letters, then processed_messages. The schema step must take them in the same order.</summary>
    [Fact]
    public async Task A_replica_that_starts_does_not_deadlock_with_a_skip()
    {
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var skip = await other.BeginTransactionAsync();
        await using (var first = new NpgsqlCommand("update dead_letters set resolved_at = now() where message_id = gen_random_uuid()", other, skip))
            await first.ExecuteNonQueryAsync();

        var schema = new Schema(infra.Db).EnsureAsync();
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (await infra.CountAsync("select count(*) from pg_locks where not granted and relation = 'dead_letters'::regclass") == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "The schema step never waited for the skip");
            await Task.Delay(50);
        }

        await using (var second = new NpgsqlCommand("insert into processed_messages (consumer, message_id) values ('schema-test', gen_random_uuid())", other, skip))
            await second.ExecuteNonQueryAsync();
        await skip.CommitAsync();
        await schema.WaitAsync(TimeSpan.FromSeconds(30));
    }
}
