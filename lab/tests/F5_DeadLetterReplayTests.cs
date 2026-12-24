namespace SampleReview.Tests;

public class F5_DeadLetterReplayTests : ReviewTest
{
    [Fact]
    public async Task A_dead_letter_can_be_replayed_after_the_cause_is_repaired()
    {
        await using var app = NewReplica();
        var http = app.CreateClient();
        await WarmUpAsync(http);

        // A fault that has nothing to do with the message: the read model's table is missing for a while.
        await ExecuteAsync("alter table order_summaries rename to order_summaries_away");
        var id = Guid.NewGuid();
        await PlaceAsync(http, id);
        Assert.True(await WithinAsync(60, async () => await QueryAsync<long>("select count(*) from dead_letters") == 1), "OrderPlaced was not dead-lettered");
        await ExecuteAsync("alter table order_summaries_away rename to order_summaries");

        // The customer pays before anybody replays OrderPlaced. If the consumer applied OrderPaid now, the replay would put the order back
        // on "Placed", and replaying OrderPaid as well would not help: the consumer skips it as a duplicate. So it has to be held back.
        await PayAsync(http, id);
        Assert.True(await WithinAsync(60, async () => await QueryAsync<long>("""
            select (select count(*) from processed_messages m join outbox o on o.id = m.message_id where o.stream_id = $1 and o.type = 'OrderPaid')
                 + (select count(*) from dead_letters where type = 'OrderPaid')
            """, id) == 1), "OrderPaid did not reach the consumer");

        var replay = await http.PostAsync($"/admin/dead-letters/{id}/replay", null);

        await WithinAsync(10, async () => await StatusAsync(http, id) == "Paid");
        var status = await StatusAsync(http, id);
        Assert.True(status == "Paid",
            $"Finding F5: the cause is repaired, but the paid order is {(status is null ? "still missing" : $"shown as {status}")}. The replay request returned {(int)replay.StatusCode}");
    }
}
