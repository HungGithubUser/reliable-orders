using System.Collections.Concurrent;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// What happens to a message when the ReceivedAsync handler throws (autoAck: false, no ack/nack in the handler), RabbitMQ.Client 7.3.1, real broker.
// Counts come from `rabbitmqctl list_queues` inside the container (real time, no management plugin needed).
public sealed class HandlerExceptionTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    IConnection _connection = null!;

    public async Task InitializeAsync()
    {
        await _rabbit.StartAsync();
        _connection = await NewConnectionAsync();
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        await _rabbit.DisposeAsync();
    }

    sealed class Rig
    {
        public IConnection Connection = null!;
        public IChannel Channel = null!;
        public readonly ConcurrentQueue<(string Id, bool Redelivered)> Deliveries = new();
        public readonly ConcurrentQueue<string> Handled = new();      // ids the handler completed without throwing
        public readonly ConcurrentQueue<string> CallbackEvents = new();
        public readonly ConcurrentQueue<string> ConnCallbackEvents = new();
        public readonly ConcurrentQueue<string> Shutdowns = new();
        public int Count(string id) => Deliveries.Count(d => d.Id == id);
    }

    // Consumer on its own connection. Handler throws for ids starting with "poison", otherwise records and (optionally) acks.
    async Task<Rig> StartConsumerAsync(string queue, ushort dispatchConcurrency, ushort prefetch, bool ackGood, Func<string, Task>? beforeThrowOrHandle = null)
    {
        var rig = new Rig { Connection = await NewConnectionAsync() };
        rig.Connection.CallbackExceptionAsync += (_, e) => { rig.ConnCallbackEvents.Enqueue(e.Exception.GetType().Name + ": " + e.Exception.Message); return Task.CompletedTask; };
        rig.Channel = await rig.Connection.CreateChannelAsync(new CreateChannelOptions(false, false, null, dispatchConcurrency));
        rig.Channel.CallbackExceptionAsync += (_, e) => { rig.CallbackEvents.Enqueue(e.Exception.GetType().Name + ": " + e.Exception.Message); return Task.CompletedTask; };
        rig.Channel.ChannelShutdownAsync += (_, e) => { rig.Shutdowns.Enqueue(e.ReplyText ?? "?"); return Task.CompletedTask; };
        await rig.Channel.BasicQosAsync(0, prefetch, false);
        var consumer = new AsyncEventingBasicConsumer(rig.Channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            var id = ea.BasicProperties.MessageId!;
            rig.Deliveries.Enqueue((id, ea.Redelivered));
            if (beforeThrowOrHandle is not null) await beforeThrowOrHandle(id);
            if (id.StartsWith("poison")) throw new InvalidOperationException("handler boom " + id);
            rig.Handled.Enqueue(id);
            if (ackGood) await rig.Channel.BasicAckAsync(ea.DeliveryTag, false);
        };
        await rig.Channel.BasicConsumeAsync(queue, autoAck: false, consumer);
        return rig;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task A_throwing_handler_leaves_the_message_unacked_and_it_is_not_redelivered_while_the_channel_stays_open(ushort concurrency)
    {
        var queue = await NewQueueAsync("poison-1");
        var rig = await StartConsumerAsync(queue, concurrency, prefetch: 10, ackGood: true);
        await WaitUntilAsync(() => rig.Deliveries.Count >= 1);
        await Task.Delay(5000);
        var (ready, unacked) = await CountsAsync(queue);
        var passive = (await PassiveReadyAsync(queue));
        output.WriteLine($"[conc={concurrency}] deliveries of poison-1 in 5s: {rig.Count("poison-1")}; ready={ready} (passive {passive}) unacked={unacked}; channel open={rig.Channel.IsOpen}; channel CallbackException events={rig.CallbackEvents.Count} [{string.Join(" | ", rig.CallbackEvents)}]; connection CallbackException events={rig.ConnCallbackEvents.Count}; shutdowns={rig.Shutdowns.Count}");
        Assert.Equal(1, rig.Count("poison-1"));
        Assert.Equal(0, ready);
        Assert.Equal(1, unacked);
        Assert.True(rig.Channel.IsOpen);
        Assert.Single(rig.CallbackEvents);
        Assert.Empty(rig.ConnCallbackEvents);
        await rig.Connection.DisposeAsync();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task After_a_throw_the_same_consumer_still_receives_and_handles_later_messages(ushort concurrency)
    {
        var queue = await NewQueueAsync("poison-1");
        var rig = await StartConsumerAsync(queue, concurrency, prefetch: 10, ackGood: true);
        await WaitUntilAsync(() => rig.Deliveries.Count >= 1);
        await Task.Delay(500);
        await PublishAsync(queue, "ok-2");
        await PublishAsync(queue, "ok-3");
        await WaitUntilAsync(() => rig.Handled.Count >= 2);
        await Task.Delay(500);
        var (ready, unacked) = await CountsAsync(queue);
        output.WriteLine($"[conc={concurrency}] prefetch 10: handled later messages=[{string.Join(",", rig.Handled)}]; ready={ready} unacked={unacked} (the poison one); channel open={rig.Channel.IsOpen}");
        Assert.Equal(2, rig.Handled.Count);
        Assert.Equal(1, unacked);
        Assert.True(rig.Channel.IsOpen);
        await rig.Connection.DisposeAsync();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task With_prefetch_1_one_throwing_message_blocks_every_later_message_until_the_channel_closes(ushort concurrency)
    {
        var queue = await NewQueueAsync("poison-1", "ok-2", "ok-3");
        var rig = await StartConsumerAsync(queue, concurrency, prefetch: 1, ackGood: true);
        await WaitUntilAsync(() => rig.Deliveries.Count >= 1);
        await Task.Delay(5000);
        var (ready, unacked) = await CountsAsync(queue);
        output.WriteLine($"[conc={concurrency}] prefetch 1: delivered=[{string.Join(",", rig.Deliveries.Select(d => d.Id))}]; handled=[{string.Join(",", rig.Handled)}]; ready={ready} unacked={unacked}");
        Assert.Equal(["poison-1"], rig.Deliveries.Select(d => d.Id).ToArray());
        Assert.Equal(2, ready);
        Assert.Equal(1, unacked);
        await rig.Channel.CloseAsync();
        var after = (ready: -1, unacked: -1);
        var until = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < until) { after = await CountsAsync(queue); if (after.ready == 3 && after.unacked == 0) break; await Task.Delay(200); }
        output.WriteLine($"[conc={concurrency}] prefetch 1 after channel close: ready={after.ready} unacked={after.unacked}");
        Assert.Equal((3, 0), after);
        await rig.Connection.DisposeAsync();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task With_prefetch_3_a_throwing_message_holds_one_slot_and_the_others_still_flow(ushort concurrency)
    {
        var queue = await NewQueueAsync("poison-1", "ok-2", "ok-3", "ok-4", "ok-5", "ok-6");
        var rig = await StartConsumerAsync(queue, concurrency, prefetch: 3, ackGood: true);
        await WaitUntilAsync(() => rig.Handled.Count >= 5);
        await Task.Delay(1000);
        var (ready, unacked) = await CountsAsync(queue);
        output.WriteLine($"[conc={concurrency}] prefetch 3: delivered=[{string.Join(",", rig.Deliveries.Select(d => d.Id))}]; handled=[{string.Join(",", rig.Handled)}]; ready={ready} unacked={unacked}");
        Assert.Equal(5, rig.Handled.Count);
        Assert.Equal(0, ready);
        Assert.Equal(1, unacked);
        await rig.Connection.DisposeAsync();
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(4, false)]
    [InlineData(1, true)]
    [InlineData(4, true)]
    public async Task Closing_the_channel_or_connection_requeues_the_unacked_message_flagged_Redelivered(ushort concurrency, bool closeConnection)
    {
        var queue = await NewQueueAsync("poison-1");
        var rig = await StartConsumerAsync(queue, concurrency, prefetch: 10, ackGood: true);
        await WaitUntilAsync(() => rig.Deliveries.Count >= 1);
        await Task.Delay(500);
        var (_, unackedBefore) = await CountsAsync(queue);
        if (closeConnection) await rig.Connection.CloseAsync(); else await rig.Channel.CloseAsync();
        await Task.Delay(1000);
        var (readyAfter, unackedAfter) = await CountsAsync(queue);

        // a fresh consumer on another connection
        var second = new ConcurrentQueue<(string Id, bool Redelivered)>();
        await using var channel = await _connection.CreateChannelAsync();
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            second.Enqueue((ea.BasicProperties.MessageId!, ea.Redelivered));
            await channel.BasicAckAsync(ea.DeliveryTag, false);
        };
        await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
        await WaitUntilAsync(() => !second.IsEmpty);
        output.WriteLine($"[conc={concurrency}] closed {(closeConnection ? "connection" : "channel")}: unacked before={unackedBefore}; after close ready={readyAfter} unacked={unackedAfter}; new consumer got [{string.Join(",", second.Select(d => $"{d.Id} redelivered={d.Redelivered}"))}]");
        Assert.Equal(1, unackedBefore);
        Assert.Equal(1, readyAfter);
        Assert.Equal(0, unackedAfter);
        Assert.Equal([("poison-1", true)], second.ToArray());
        await rig.Connection.DisposeAsync();
    }

    async Task<(int Ready, int Unacked)> CountsAsync(string queue)
    {
        var result = await _rabbit.ExecAsync(["rabbitmqctl", "list_queues", "--quiet", "--no-table-headers", "name", "messages_ready", "messages_unacknowledged"]);
        foreach (var line in result.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Trim().Split('\t', ' ').Where(p => p.Length > 0).ToArray();
            if (parts.Length == 3 && parts[0] == queue) return (int.Parse(parts[1]), int.Parse(parts[2]));
        }
        throw new InvalidOperationException("queue not in list_queues output: " + result.Stdout + result.Stderr);
    }

    async Task<uint> PassiveReadyAsync(string queue)
    {
        await using var channel = await _connection.CreateChannelAsync();
        return (await channel.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    async Task<string> NewQueueAsync(params string[] ids)
    {
        var queue = $"handler-ex-{Guid.NewGuid():N}";
        await using var channel = await _connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);
        foreach (var id in ids) await PublishAsync(queue, id);
        return queue;
    }

    async Task PublishAsync(string queue, string id)
    {
        await using var channel = await _connection.CreateChannelAsync();
        await channel.BasicPublishAsync("", queue, mandatory: false, new BasicProperties { Persistent = true, MessageId = id }, new byte[] { 1 });
    }

    async Task<IConnection> NewConnectionAsync() =>
        await new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) }.CreateConnectionAsync();

    static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException();
            await Task.Delay(20);
        }
    }
}
