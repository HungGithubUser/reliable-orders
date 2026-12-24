using System.Collections.Concurrent;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Orders.Api.Messaging;

namespace SampleReview.Tests;

public class F2_TwoReplicasTests : ReviewTest
{
    [Fact]
    public async Task Two_replicas_publish_the_events_of_one_order_in_order()
    {
        var broker = new SlowForOrderPlaced(new KafkaPublisher(Options));
        await using var one = NewReplica(web => web.ConfigureTestServices(s => s.AddSingleton<IMessagePublisher>(broker)));
        await using var two = NewReplica(web => web.ConfigureTestServices(s => s.AddSingleton<IMessagePublisher>(broker)));
        var http = one.CreateClient();
        two.CreateClient();

        var id = Guid.NewGuid();
        await PlaceAsync(http, id);
        await broker.PublishingOrderPlaced.Task.WaitAsync(TimeSpan.FromSeconds(30)); // one replica is busy with OrderPlaced
        await PayAsync(http, id);
        await WithinAsync(5, () => Task.FromResult(!broker.Published.IsEmpty)); // the other one gets its chance to overtake
        broker.LetOrderPlacedThrough.SetResult();

        Assert.True(await WithinAsync(60, async () => await QueryAsync<long>(
            "select count(*) from processed_messages where message_id in (select id from outbox where stream_id = $1)", id) == 2),
            "The consumer did not handle both events");
        var order = string.Join(", ", broker.Published);
        var status = await StatusAsync(http, id);
        Assert.True(order == "OrderPlaced, OrderPaid" && status == "Paid",
            $"Finding F2: the events reached Kafka as {order}, and the paid order is shown as {status}");
    }

    /// <summary>The service's own publisher, except that OrderPlaced has to wait, as on a slow connection to the broker.</summary>
    private sealed class SlowForOrderPlaced(KafkaPublisher kafka) : IMessagePublisher, IDisposable
    {
        public TaskCompletionSource PublishingOrderPlaced { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource LetOrderPlacedThrough { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ConcurrentQueue<string> Published { get; } = new();

        public async Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            if (message.Type == "OrderPlaced")
            {
                PublishingOrderPlaced.TrySetResult();
                await LetOrderPlacedThrough.Task.WaitAsync(ct);
            }
            await kafka.PublishAsync(message, ct);
            Published.Enqueue(message.Type);
        }

        public void Dispose() => kafka.Dispose();
    }
}
