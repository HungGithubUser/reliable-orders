using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;

namespace Orders.Tests;

/// <summary>
/// Finding F2 of the sample reliability review: every API replica runs a relay.
/// Two relays must never publish one order's events out of order.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class RelayConcurrencyTests(Infrastructure infra)
{
    [Fact]
    public async Task Two_relays_publish_the_events_of_one_order_in_order()
    {
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var store = new EventStore(infra.Db);
        var id = Guid.NewGuid();
        await store.AppendAsync(id, 0, [new OrderPlaced(id, "c-1", 10m, DateTimeOffset.UtcNow)], default);
        await store.AppendAsync(id, 1, [new OrderPaid(id, "pay-1", DateTimeOffset.UtcNow)], default);

        var published = new ConcurrentQueue<Guid>();
        var publisherA = new RecordingPublisher(published, TimeSpan.FromMilliseconds(500));
        var replicaA = new OutboxRelay(infra.Db, publisherA, NullLogger<OutboxRelay>.Instance);
        var replicaB = new OutboxRelay(infra.Db, new RecordingPublisher(published, TimeSpan.Zero), NullLogger<OutboxRelay>.Instance);

        var slow = replicaA.PublishBatchAsync(1, default); // takes OrderPlaced and publishes it slowly
        await publisherA.Started.Task.WaitAsync(TimeSpan.FromSeconds(10)); // it holds the lock now
        await replicaB.PublishBatchAsync(1, default);      // runs while replica A is still busy
        await slow;
        while (await replicaB.PublishBatchAsync(1, default) > 0) { } // publish whatever is left

        var expected = new List<Guid>();
        await using (var cmd = infra.Db.CreateCommand("select id from outbox where stream_id = $1 order by seq"))
        {
            cmd.Parameters.Add(new Npgsql.NpgsqlParameter { Value = id });
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync()) expected.Add(reader.GetGuid(0));
        }
        Assert.Equal(expected, published.Where(expected.Contains).ToList());
    }

    private sealed class RecordingPublisher(ConcurrentQueue<Guid> published, TimeSpan delay) : IMessagePublisher
    {
        public readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            Started.TrySetResult();
            await Task.Delay(delay, ct);
            published.Enqueue(message.Id);
        }
    }
}
