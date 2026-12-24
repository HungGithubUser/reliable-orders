using System.Collections.Concurrent;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace D48.RabbitDeliveryTag;

// When does the broker answer "unknown delivery tag", and what happens to the other unacked messages?
// Counts come from `rabbitmqctl list_queues` in the container. At the end of a case a new consumer reads what is left in the queue.
public sealed class RabbitFixture : IAsyncLifetime
{
    public RabbitMqContainer Rabbit { get; } = new RabbitMqBuilder("rabbitmq:4.1-alpine").WithName($"d48-rabbit-{Guid.NewGuid():N}").Build();
    public Task InitializeAsync() => Rabbit.StartAsync();
    public Task DisposeAsync() => Rabbit.DisposeAsync().AsTask();
}

public sealed class DeliveryTagTests(RabbitFixture fixture, ITestOutputHelper output) : IClassFixture<RabbitFixture>, IAsyncLifetime
{
    IConnection _connection = null!;
    public async Task InitializeAsync() => _connection = await new ConnectionFactory
    { Uri = new Uri(fixture.Rabbit.GetConnectionString()), NetworkRecoveryInterval = TimeSpan.FromSeconds(1) }.CreateConnectionAsync();
    public async Task DisposeAsync() => await _connection.DisposeAsync();

    sealed record Delivery(string Id, ulong Tag, bool Redelivered) { public override string ToString() => $"{Id}/tag {Tag}{(Redelivered ? "/redelivered" : "")}"; }

    // A channel, what was delivered on it, and why it closed.
    sealed class Ch
    {
        public IChannel Channel = null!;
        public readonly ConcurrentQueue<Delivery> Got = new();
        public readonly TaskCompletionSource<ShutdownEventArgs> Closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ulong Tag(string id) => Got.First(d => d.Id == id).Tag;
    }

    async Task<Ch> OpenAsync()
    {
        var c = new Ch { Channel = await _connection.CreateChannelAsync() };
        c.Channel.ChannelShutdownAsync += (_, e) => { c.Closed.TrySetResult(e); return Task.CompletedTask; };
        return c;
    }

    static async Task ConsumeAsync(Ch c, string queue, int expect, bool autoAck = false)
    {
        await c.Channel.BasicQosAsync(0, 10, false);
        var consumer = new AsyncEventingBasicConsumer(c.Channel);
        consumer.ReceivedAsync += (_, d) => { c.Got.Enqueue(new(Encoding.UTF8.GetString(d.Body.Span), d.DeliveryTag, d.Redelivered)); return Task.CompletedTask; };
        await c.Channel.BasicConsumeAsync(queue, autoAck, consumer);
        await UntilAsync(() => Task.FromResult(c.Got.Count >= expect), $"{expect} deliveries");
    }

    async Task<string> QueueAsync(params string[] ids)
    {
        var queue = $"q-{Guid.NewGuid():N}";
        await using var channel = await _connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false);
        foreach (var id in ids) await channel.BasicPublishAsync("", queue, true, Encoding.UTF8.GetBytes(id));
        return queue;
    }

    async Task<(int Ready, int Unacked)> CountsAsync(string queue)
    {
        var r = await fixture.Rabbit.ExecAsync(["rabbitmqctl", "list_queues", "-q", "--no-table-headers", "name", "messages_ready", "messages_unacknowledged"]);
        var row = r.Stdout.Split('\n').Select(l => l.Split('\t', ' ', StringSplitOptions.RemoveEmptyEntries)).Single(f => f.Length == 3 && f[0] == queue);
        return (int.Parse(row[1]), int.Parse(row[2]));
    }

    static async Task UntilAsync(Func<Task<bool>> done, string what)
    {
        for (var until = DateTime.UtcNow.AddSeconds(30); !await done(); await Task.Delay(100))
            if (DateTime.UtcNow > until) throw new TimeoutException($"waited 30 s for: {what}");
    }
    Task CountsBecomeAsync(string queue, int ready, int unacked) => UntilAsync(async () => await CountsAsync(queue) == (ready, unacked), $"ready {ready}, unacked {unacked}");

    // Awaits the ack, then gives the broker time to answer. Null = the channel is still open after 5 seconds.
    async Task<ShutdownEventArgs?> AckAsync(string name, Ch c, ulong tag)
    {
        var thrown = await Record.ExceptionAsync(async () => await c.Channel.BasicAckAsync(tag, multiple: false));
        await Task.WhenAny(c.Closed.Task, Task.Delay(TimeSpan.FromSeconds(5)));
        var closed = c.Closed.Task.IsCompleted ? c.Closed.Task.Result : null;
        output.WriteLine($"RESULT {name}: BasicAckAsync({tag}) {(thrown is null ? "returned without an exception" : "threw " + thrown.GetType().Name)}; channel {(closed is null ? "still open after 5 s" : "closed")}");
        if (closed is not null) output.WriteLine($"TEXT {name}, ChannelShutdownAsync: {closed}");
        Assert.Null(thrown);
        return closed;
    }

    // What the next call on the closed channel throws: this is the text that lands in most logs.
    async Task NextCallAsync(string name, Ch c)
    {
        var e = await Assert.ThrowsAsync<AlreadyClosedException>(async () => await c.Channel.BasicAckAsync(2, false));
        output.WriteLine($"TEXT {name}, next call on the channel: {e.GetType().FullName}: {e.Message}");
    }

    static void IsUnknownTag(ShutdownEventArgs? e, ulong tag)
    {
        Assert.NotNull(e);
        Assert.Equal(406, e.ReplyCode);
        Assert.Equal($"PRECONDITION_FAILED - unknown delivery tag {tag}", e.ReplyText);
    }

    // Everything still in the queue, read and acked by a new consumer. Afterwards the queue has to be empty.
    async Task<string> RestAsync(string name, string queue)
    {
        var (ready, unacked) = await CountsAsync(queue);
        var reader = await OpenAsync();
        await ConsumeAsync(reader, queue, ready);
        await Task.Delay(500);
        foreach (var d in reader.Got) await reader.Channel.BasicAckAsync(d.Tag, false);
        await CountsBecomeAsync(queue, 0, unacked);
        await reader.Channel.DisposeAsync();
        var rest = string.Join(", ", reader.Got.Select(d => d.Id + (d.Redelivered ? " redelivered" : "")));
        output.WriteLine($"RESULT {name}: ready={ready}, unacked={unacked} before the new consumer; it got [{rest}]");
        return rest;
    }

    static readonly string[] Five = ["m1", "m2", "m3", "m4", "m5"];
    static string Again(params string[] ids) => string.Join(", ", ids.Select(i => i + " redelivered"));

    [Fact]
    public async Task R0_control_every_tag_once()
    {
        var q = await QueueAsync(Five);
        var a = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        await CountsBecomeAsync(q, 0, 5);
        foreach (var d in a.Got) await a.Channel.BasicAckAsync(d.Tag, false);
        await Task.WhenAny(a.Closed.Task, Task.Delay(5000));
        output.WriteLine($"RESULT R0 control: got [{string.Join(", ", a.Got)}]; channel open={a.Channel.IsOpen}");
        Assert.True(a.Channel.IsOpen);
        Assert.Equal("", await RestAsync("R0 control", q));
        Assert.Equal((0, 0), await CountsAsync(q));
    }

    [Fact]
    public async Task R1_double_ack()
    {
        var q = await QueueAsync(Five);
        var a = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        Assert.Null(await AckAsync("R1 first ack", a, 1));
        await CountsBecomeAsync(q, 0, 4);
        IsUnknownTag(await AckAsync("R1 second ack", a, 1), 1);
        await NextCallAsync("R1", a);
        await CountsBecomeAsync(q, 4, 0);
        Assert.Equal(Again("m2", "m3", "m4", "m5"), await RestAsync("R1", q));
    }

    [Fact]
    public async Task R2a_other_channel_without_messages()
    {
        var q = await QueueAsync(Five);
        Ch a = await OpenAsync(), b = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        IsUnknownTag(await AckAsync("R2a ack on B", b, 1), 1);
        await NextCallAsync("R2a", b);
        var counts = await CountsAsync(q);
        output.WriteLine($"RESULT R2a: A open={a.Channel.IsOpen}, ready={counts.Ready}, unacked={counts.Unacked}");
        Assert.True(a.Channel.IsOpen);
        Assert.Equal((0, 5), counts);
        foreach (var d in a.Got) await a.Channel.BasicAckAsync(d.Tag, false);   // A still can
        await CountsBecomeAsync(q, 0, 0);
        Assert.True(a.Channel.IsOpen);
    }

    [Fact]
    public async Task R2b_other_channel_with_the_same_tag()
    {
        string q = await QueueAsync(Five), other = await QueueAsync("n1");
        Ch a = await OpenAsync(), b = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        await ConsumeAsync(b, other, 1);
        Assert.Equal(1ul, a.Tag("m1"));
        Assert.Equal(1ul, b.Tag("n1"));
        Assert.Null(await AckAsync("R2b ack of m1 on B", b, a.Tag("m1")));
        var (mine, others) = (await CountsAsync(q), await CountsAsync(other));
        output.WriteLine($"RESULT R2b: queue of A ready={mine.Ready}, unacked={mine.Unacked}; queue of B (n1) ready={others.Ready}, unacked={others.Unacked}");
        Assert.Equal((0, 5), mine);
        Assert.Equal((0, 0), others);
        await a.Channel.CloseAsync();
        await b.Channel.CloseAsync();
        await CountsBecomeAsync(q, 5, 0);
        Assert.Equal(Again(Five), await RestAsync("R2b queue of A after both channels closed", q));
        Assert.Equal("", await RestAsync("R2b queue of B after both channels closed", other));
    }

    [Fact]
    public async Task R3a_reopened_channel_that_has_no_messages_yet()
    {
        var q = await QueueAsync(Five);
        var a = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        await a.Channel.CloseAsync();
        var a2 = await OpenAsync();
        IsUnknownTag(await AckAsync("R3a old tag on A2", a2, a.Tag("m1")), 1);
        await NextCallAsync("R3a", a2);
        await CountsBecomeAsync(q, 5, 0);
        Assert.Equal(Again(Five), await RestAsync("R3a", q));
    }

    [Fact]
    public async Task R3b_reopened_channel_with_new_tags()
    {
        var q = await QueueAsync(Five);
        var a = await OpenAsync();
        await ConsumeAsync(a, q, 5);
        await a.Channel.BasicAckAsync(a.Tag("m1"), false);
        await CountsBecomeAsync(q, 0, 4);
        await a.Channel.CloseAsync();
        var a2 = await OpenAsync();
        await ConsumeAsync(a2, q, 4);
        output.WriteLine($"RESULT R3b: A2 got [{string.Join(", ", a2.Got)}]; the old tag of m2 is {a.Tag("m2")}");
        Assert.Null(await AckAsync("R3b old tag of m2 on A2", a2, a.Tag("m2")));
        await CountsBecomeAsync(q, 0, 3);
        await a2.Channel.CloseAsync();
        await CountsBecomeAsync(q, 3, 0);
        Assert.Equal(Again("m2", "m4", "m5"), await RestAsync("R3b", q));   // m3 is gone, nobody handled it
    }

    [Fact]
    public async Task R3c_connection_recovered_by_the_client()
    {
        var q = await QueueAsync(Five);
        // Its own connection, because the broker closes it.
        await using var connection = await new ConnectionFactory
        { Uri = new Uri(fixture.Rabbit.GetConnectionString()), NetworkRecoveryInterval = TimeSpan.FromSeconds(1), ClientProvidedName = "to-close" }.CreateConnectionAsync();
        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.RecoverySucceededAsync += (_, _) => { recovered.TrySetResult(); return Task.CompletedTask; };
        var closes = new ConcurrentQueue<string>();
        var a = new Ch { Channel = await connection.CreateChannelAsync() };
        a.Channel.ChannelShutdownAsync += (_, e) => { closes.Enqueue($"{e.ReplyCode} {e.ReplyText}"); return Task.CompletedTask; };
        await ConsumeAsync(a, q, 5);
        var oldTag = a.Tag("m1");

        var pid = (await fixture.Rabbit.ExecAsync(["rabbitmqctl", "list_connections", "-q", "--no-table-headers", "pid", "client_properties"])).Stdout
            .Split('\n').Single(l => l.Contains("to-close")).Split('\t', ' ')[0];
        var close = await fixture.Rabbit.ExecAsync(["rabbitmqctl", "close_connection", pid, "test"]);
        Assert.Equal(0, close.ExitCode);
        await recovered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await UntilAsync(() => Task.FromResult(a.Got.Count >= 10), "5 redeliveries");

        var before = closes.Count;
        var thrown = await Record.ExceptionAsync(async () => await a.Channel.BasicAckAsync(oldTag, false));
        await Task.Delay(5000);
        var counts = await CountsAsync(q);
        output.WriteLine($"RESULT R3c: closes before the ack=[{string.Join("; ", closes)}]; got [{string.Join(", ", a.Got)}]; ack of old tag {oldTag}: {thrown?.GetType().Name ?? "no exception"}, " +
                         $"closes after it={closes.Count - before}, open={a.Channel.IsOpen}, ready={counts.Ready}, unacked={counts.Unacked}");
        Assert.Null(thrown);
        Assert.Equal(before, closes.Count);
        Assert.True(a.Channel.IsOpen);
        Assert.Equal((0, 5), counts);
        foreach (var d in a.Got.Where(d => d.Redelivered)) await a.Channel.BasicAckAsync(d.Tag, false);   // the new tags work
        await CountsBecomeAsync(q, 0, 0);
    }

    [Fact]
    public async Task R4_auto_ack_and_ack()
    {
        var q = await QueueAsync(Five);
        var a = await OpenAsync();
        await ConsumeAsync(a, q, 5, autoAck: true);
        IsUnknownTag(await AckAsync("R4 ack with autoAck on", a, 1), 1);
        await NextCallAsync("R4", a);
        Assert.Equal("", await RestAsync("R4", q));
        Assert.Equal((0, 0), await CountsAsync(q));
    }
}
