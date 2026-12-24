using Orders.Api.Infrastructure;

namespace SampleReview.Tests;

public class F6_TableGrowthTests : ReviewTest
{
    [Fact]
    public async Task Old_published_rows_and_processed_ids_are_deleted()
    {
        await new Schema(Db).EnsureAsync();
        await ExecuteAsync("""
            insert into outbox (id, stream_id, type, payload, created_at, published_at)
            select gen_random_uuid(), gen_random_uuid(), 'OrderPlaced', '{}', now() - interval '400 days', now() - interval '400 days'
            from generate_series(1, 100);
            insert into processed_messages (consumer, message_id, processed_at)
            select 'order-summaries', gen_random_uuid(), now() - interval '400 days'
            from generate_series(1, 100);
            """);

        await using var app = NewReplica();
        await WarmUpAsync(app.CreateClient()); // also writes one new row to each table

        await WithinAsync(20, async () => await OldRowsAsync() == (0, 0));
        var (outbox, processed) = await OldRowsAsync();
        Assert.True((outbox, processed) == (0, 0),
            $"Finding F6: {outbox} published outbox rows and {processed} processed ids of 400 days old are still there");
        Assert.Equal(1, await QueryAsync<long>("select count(*) from outbox")); // the new rows are not deleted
        Assert.Equal(1, await QueryAsync<long>("select count(*) from processed_messages"));
    }

    private async Task<(long Outbox, long Processed)> OldRowsAsync() => (
        await QueryAsync<long>("select count(*) from outbox where published_at < now() - interval '1 day'"),
        await QueryAsync<long>("select count(*) from processed_messages where processed_at < now() - interval '1 day'"));
}
