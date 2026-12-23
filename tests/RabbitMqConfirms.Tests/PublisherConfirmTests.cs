using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// What BasicPublishAsync tells you, with and without publisher confirms (RabbitMQ.Client 7, real broker).
// Without confirms, a completed BasicPublishAsync only means the frame is in the client's send queue,
// not that it was written to the connection.
public sealed class PublisherConfirmTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    IConnection _connection = null!;

    static readonly CreateChannelOptions NoConfirms = new(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false);
    static readonly CreateChannelOptions Confirms = new(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true);
    static readonly BasicProperties Persistent = new() { Persistent = true };

    public async Task InitializeAsync()
    {
        await _rabbit.StartAsync();
        _connection = await new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) }.CreateConnectionAsync();
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _rabbit.DisposeAsync();
    }

    [Fact]
    public async Task Without_confirms_publishing_to_a_full_queue_succeeds_and_the_messages_are_gone()
    {
        var queue = await DeclareQueueWithLimitAsync(10);
        await using var channel = await _connection.CreateChannelAsync(NoConfirms);

        var failed = 0;
        for (var i = 0; i < 20; i++)
        {
            try { await channel.BasicPublishAsync("", queue, mandatory: false, Persistent, Body(i)); }
            catch (PublishException) { failed++; }
        }

        Assert.Equal(0, failed);                           // every publish "succeeded"
        Assert.Equal(10u, await SettledMessageCountAsync(queue)); // but half of them were dropped by the broker
    }

    [Fact]
    public async Task With_confirms_publishing_to_a_full_queue_throws_for_every_rejected_message()
    {
        var queue = await DeclareQueueWithLimitAsync(10);
        await using var channel = await _connection.CreateChannelAsync(Confirms);

        var failed = 0;
        for (var i = 0; i < 20; i++)
        {
            try { await channel.BasicPublishAsync("", queue, mandatory: false, Persistent, Body(i)); }
            catch (PublishException e) when (!e.IsReturn) { failed++; } // basic.nack from the broker
        }

        Assert.Equal(10, failed);
        Assert.Equal(10u, await MessageCountAsync(queue));
    }

    [Fact]
    public async Task Confirms_alone_do_not_catch_an_unroutable_message_mandatory_does()
    {
        const string exchange = "orders-unbound";
        await using var setup = await _connection.CreateChannelAsync();
        await setup.ExchangeDeclareAsync(exchange, ExchangeType.Direct, durable: true);
        await using var channel = await _connection.CreateChannelAsync(Confirms);

        // No queue is bound: the broker drops the message and still confirms it.
        await channel.BasicPublishAsync(exchange, "order.created", mandatory: false, Persistent, Body(1));

        // With mandatory, the broker returns it and the awaited publish throws.
        var e = await Assert.ThrowsAsync<PublishReturnException>(async () =>
            await channel.BasicPublishAsync(exchange, "order.created", mandatory: true, Persistent, Body(2)));
        Assert.Equal(312, e.ReplyCode); // NO_ROUTE
    }

    [Fact]
    public async Task Benchmark_awaiting_each_confirm_against_batches()
    {
        if (Environment.GetEnvironmentVariable("ORDERS_BENCH") != "1")
            return; // timing only; run with ORDERS_BENCH=1

        const int count = 5_000;
        for (var run = 1; run <= 2; run++)
        {
            output.WriteLine($"run {run}: no confirms {await TimeAsync(NoConfirms, count, batch: 1):F2} s");
            var classic = await TimeAsync(Confirms, count, batch: 1);
            output.WriteLine($"run {run}: await each confirm {classic:F2} s");
            output.WriteLine($"run {run}: confirms, batches of 100 {await TimeAsync(Confirms, count, batch: 100):F2} s");

            // A quorum queue syncs its log to disk before it confirms; a classic queue does not wait for that.
            var quorum = await TimeAsync(Confirms, count, batch: 1, queueType: "quorum");
            output.WriteLine($"run {run}: quorum queue, await each confirm {quorum:F2} s, {quorum / classic:F1} times the classic queue");
            output.WriteLine($"run {run}: quorum queue, confirms, batches of 100 {await TimeAsync(Confirms, count, batch: 100, queueType: "quorum"):F2} s");
        }
    }

    async Task<double> TimeAsync(CreateChannelOptions options, int count, int batch, string queueType = "classic")
    {
        var queue = $"bench-{Guid.NewGuid():N}";
        await using var setup = await _connection.CreateChannelAsync();
        await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = queueType });
        await using var channel = await _connection.CreateChannelAsync(options);

        var stopwatch = Stopwatch.StartNew();
        var pending = new List<Task>(batch);
        for (var i = 0; i < count; i++)
        {
            pending.Add(channel.BasicPublishAsync("", queue, mandatory: false, Persistent, Body(i)).AsTask());
            if (pending.Count == batch)
            {
                await Task.WhenAll(pending);
                pending.Clear();
            }
        }
        await Task.WhenAll(pending);
        // Without confirms the loop ends before the broker has the messages; stop the clock when it has them all.
        while (await MessageCountAsync(queue) < count)
            await Task.Delay(1);
        return stopwatch.Elapsed.TotalSeconds;
    }

    async Task<string> DeclareQueueWithLimitAsync(int maxLength)
    {
        var queue = $"orders-{Guid.NewGuid():N}";
        await using var setup = await _connection.CreateChannelAsync();
        await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-max-length"] = maxLength, ["x-overflow"] = "reject-publish" });
        return queue;
    }

    // Without confirms the publishes may still be in flight: wait until the count stops changing.
    async Task<uint> SettledMessageCountAsync(string queue)
    {
        var last = uint.MaxValue;
        for (var i = 0; i < 50; i++)
        {
            var now = await MessageCountAsync(queue);
            if (now == last) return now;
            last = now;
            await Task.Delay(100);
        }
        return last;
    }

    async Task<uint> MessageCountAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        return (await channel.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    static ReadOnlyMemory<byte> Body(int i) => System.Text.Encoding.UTF8.GetBytes($"{{\"orderId\":{i}}}");
}
