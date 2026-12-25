using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace RabbitMqConfirms.Tests;

// The connection drops, and the first reconnect is accepted, stays open and is never answered
// (a hanging load balancer or a frozen broker process can do that).
// Does the consumer come back by itself? Automatic recovery is on, as it is by default.
//  - RabbitMQ.Client 7.3.0 and later: yes. The attempt times out and the next one succeeds.
//  - 7.2.2: not in the 75 seconds of this test. The attempt has no time limit, and no recovery error event is raised.
//    Cause and fix: https://github.com/rabbitmq/rabbitmq-dotnet-client/issues/1871
// Run both:
//   dotnet test tests/RabbitMqConfirms.Tests --filter StuckReconnect
//   dotnet test tests/RabbitMqConfirms.Tests --filter StuckReconnect -p:RabbitMqClientVersion=7.2.2
public sealed class StuckReconnectTests(ITestOutputHelper output) : IAsyncLifetime
{
    const string Queue = "orders";
    static readonly TimeSpan Window = TimeSpan.FromSeconds(75);  // the version with the fix needs about 20 s

    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    readonly ConcurrentQueue<string> _handled = new();
    ReconnectProxy _proxy = null!;
    IConnection _connection = null!;
    IChannel _channel = null!;
    AsyncEventingBasicConsumer _consumer = null!;
    int _recoveryErrors;

    public async Task InitializeAsync()
    {
        await _rabbit.StartAsync();
        _proxy = new ReconnectProxy(_rabbit.Hostname, _rabbit.GetMappedPublicPort(5672));
        await StartConsumerAsync();
        await PublishAsync("before");
        Assert.True(await HandledWithinAsync("before", TimeSpan.FromSeconds(30)));
        Assert.True(ConsumerIsHealthy());
    }

    public async Task DisposeAsync()
    {
        await _connection.DisposeAsync();
        _proxy.Dispose();
        await _rabbit.DisposeAsync();
    }

    // For a health check: all three have to be true. Report a problem when it stays false, not at the first false:
    // it is also false for a moment during a normal reconnect. It does not notice a handler that hangs.
    bool ConsumerIsHealthy() => _connection.IsOpen && _channel.IsOpen && _consumer.IsRunning;

    [Fact]
    public async Task First_reconnect_is_never_answered()
    {
        _proxy.CutAndLeaveNextUnanswered();
        await PublishAsync("after");  // straight to the broker, which is up all the time

        var cameBack = await HandledWithinAsync("after", Window);
        output.WriteLine($"RabbitMQ.Client {RabbitMqClientVersion.Current}: came back {cameBack}, healthy {ConsumerIsHealthy()}, " +
                         $"recovery errors {_recoveryErrors}, connections {_proxy.Accepted}, unanswered {_proxy.Unanswered}");

        Assert.Equal(1, _proxy.Unanswered);
        Assert.Equal(RabbitMqClientVersion.GivesUpOnUnansweredConnection, cameBack);
        Assert.Equal(cameBack, ConsumerIsHealthy());  // the health check sees the difference
        if (cameBack) return;

        Assert.Equal(0, _recoveryErrors);     // nothing was reported
        Assert.Equal(2, _proxy.Accepted);     // the first connection and the unanswered one: there was no further attempt

        // What helps without an upgrade: drop the connection and open a new one.
        await _connection.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
        await StartConsumerAsync();
        Assert.True(await HandledWithinAsync("after", TimeSpan.FromSeconds(30)));
        Assert.True(ConsumerIsHealthy());
    }

    // Control: an ordinary broker restart. Every version comes back by itself.
    [Fact]
    public async Task Broker_restarts()
    {
        Assert.Equal(0, (await _rabbit.ExecAsync(["rabbitmqctl", "stop_app"])).ExitCode);
        await Task.Delay(TimeSpan.FromSeconds(5));
        Assert.False(ConsumerIsHealthy());
        Assert.Equal(0, (await _rabbit.ExecAsync(["rabbitmqctl", "start_app"])).ExitCode);
        await PublishAsync("after");

        var cameBack = await HandledWithinAsync("after", Window);
        output.WriteLine($"RabbitMQ.Client {RabbitMqClientVersion.Current}: came back {cameBack}, healthy {ConsumerIsHealthy()}, connections {_proxy.Accepted}");

        Assert.True(cameBack);
        Assert.True(ConsumerIsHealthy());
        Assert.Equal(0, _proxy.Unanswered);
    }

    async Task StartConsumerAsync()
    {
        var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = _proxy.Port, UserName = RabbitMqBuilder.DefaultUsername, Password = RabbitMqBuilder.DefaultPassword };
        _connection = await factory.CreateConnectionAsync();
        _connection.ConnectionRecoveryErrorAsync += (_, _) => { Interlocked.Increment(ref _recoveryErrors); return Task.CompletedTask; };
        var channel = _channel = await _connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(Queue, durable: true, exclusive: false, autoDelete: false);
        _consumer = new AsyncEventingBasicConsumer(channel);
        _consumer.ReceivedAsync += async (_, delivery) =>
        {
            _handled.Enqueue(Encoding.UTF8.GetString(delivery.Body.Span));
            await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false);
        };
        await channel.BasicConsumeAsync(Queue, autoAck: false, _consumer);
    }

    // On its own connection, not through the proxy.
    async Task PublishAsync(string message)
    {
        var factory = new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) };
        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
        await channel.BasicPublishAsync("", Queue, mandatory: true, new BasicProperties { Persistent = true }, Encoding.UTF8.GetBytes(message));
    }

    async Task<bool> HandledWithinAsync(string message, TimeSpan limit)
    {
        for (var waited = Stopwatch.StartNew(); waited.Elapsed < limit; await Task.Delay(250))
            if (_handled.Contains(message)) return true;
        return false;
    }
}
