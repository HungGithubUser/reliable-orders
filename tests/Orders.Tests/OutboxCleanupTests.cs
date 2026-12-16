using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Messaging;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class OutboxCleanupTests(Infrastructure infra)
{
    [Fact]
    public async Task Cleanup_deletes_only_rows_published_before_the_cutoff()
    {
        var oldPublished = Guid.NewGuid();
        var recentPublished = Guid.NewGuid();
        var oldUnpublished = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;
        await Insert(oldPublished, now.AddDays(-9), now.AddDays(-8));
        await Insert(recentPublished, now.AddDays(-2), now.AddDays(-1));
        await Insert(oldUnpublished, now.AddDays(-30), null); // stuck for a month: must stay, someone has to look at it

        await new OutboxCleanup(infra.Db, NullLogger<OutboxCleanup>.Instance).DeletePublishedBeforeAsync(now - OutboxCleanup.Retention, default);

        Assert.Equal(0, await infra.CountAsync("select count(*) from outbox where id = $1", oldPublished));
        Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where id = $1", recentPublished));
        Assert.Equal(1, await infra.CountAsync("select count(*) from outbox where id = $1", oldUnpublished));

        await infra.ExecuteAsync("update outbox set published_at = now() where id = $1", oldUnpublished); // don't leave it for other tests
    }

    [Fact]
    public async Task Cleanup_deletes_a_large_backlog_in_batches()
    {
        var cutoff = DateTimeOffset.UtcNow.AddDays(-7);
        await infra.ExecuteAsync("""
            insert into outbox (id, stream_id, type, payload, created_at, published_at)
            select gen_random_uuid(), gen_random_uuid(), 'Old', '{}'::jsonb, $1, $1
            from generate_series(1, 2500)
            """, cutoff.AddDays(-1));

        await new OutboxCleanup(infra.Db, NullLogger<OutboxCleanup>.Instance).DeletePublishedBeforeAsync(cutoff, default);

        Assert.Equal(0, await infra.CountAsync("select count(*) from outbox where published_at < $1", cutoff));
    }

    [Fact]
    public async Task Cleanup_deletes_processed_ids_older_than_their_retention_and_keeps_recent_ones()
    {
        var old = Guid.NewGuid();
        var recent = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;
        await infra.ExecuteAsync("insert into processed_messages (consumer, message_id, processed_at) values ('cleanup-test', $1, $2), ('cleanup-test', $3, $4)",
            old, now.AddDays(-20), recent, now.AddDays(-3)); // 3 days: Kafka may still redeliver it, the id must stay

        await new OutboxCleanup(infra.Db, NullLogger<OutboxCleanup>.Instance).DeleteProcessedBeforeAsync(now - OutboxCleanup.ProcessedRetention, default);

        Assert.Equal(0, await infra.CountAsync("select count(*) from processed_messages where message_id = $1", old));
        Assert.Equal(1, await infra.CountAsync("select count(*) from processed_messages where message_id = $1", recent));
    }

    private Task Insert(Guid id, DateTimeOffset created, DateTimeOffset? published) =>
        infra.ExecuteAsync("insert into outbox (id, stream_id, type, payload, created_at, published_at) values ($1, $2, 'OrderNoted', '{}'::jsonb, $3, $4)",
            id, Guid.NewGuid(), created, published is null ? DBNull.Value : published.Value);
}
