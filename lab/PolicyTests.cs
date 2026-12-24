using System.Text;
using System.Threading.Channels;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace D50.RabbitPolicy;

// Does a delivery-limit policy take effect on a quorum queue that already exists?
// Per case: declare the queue, publish one message, set the policy, then reject every delivery with requeue and count the deliveries.
public abstract class PolicyTests(string version, ITestOutputHelper output) : IAsyncLifetime
{
    const int Cap = 45; // stop here when the message keeps coming back
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder($"rabbitmq:{version}-alpine").WithName($"d50-rabbit-{Guid.NewGuid():N}").Build();
    IConnection _connection = null!;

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
    public async Task Deliveries_until_the_message_leaves_the_queue()
    {
        var reported = Encoding.UTF8.GetString((byte[])_connection.ServerProperties!["version"]!);
        Assert.Equal(version, reported);

        var wrong = new List<string>();
        async Task Case(string name, int expected, int? argument = null, string[]? policies = null, bool remove = false, bool policyFirst = false, int waitSeconds = 0)
        {
            var (deliveries, left, lastCount) = await RunAsync(argument, policies ?? [], remove, policyFirst, waitSeconds);
            output.WriteLine($"RESULT {version} | {name} | deliveries {deliveries}{(deliveries == Cap ? " (stopped by the test)" : "")} | last x-delivery-count {lastCount} | left in queue {left}");
            if (deliveries != expected || left != (expected == Cap ? 1u : 0u)) wrong.Add($"{name}: expected {expected}, got {deliveries}, left {left}");
        }

        const string two = """{"delivery-limit":2}""";
        await Case("control: no limit", 21);
        await Case("control: argument 2", 3, argument: 2);
        await Case("policy 2, at once", 3, policies: [two]);
        await Case("policy 2, 12 s later", 3, policies: [two], waitSeconds: 12);
        await Case("policy max-length, then delivery-limit 2 added", 3, policies: ["""{"max-length":100}""", """{"max-length":100,"delivery-limit":2}"""]);
        await Case("policy 2, then removed", 21, policies: [two], remove: true);
        await Case("policy 2 before the queue", 3, policies: [two], policyFirst: true);
        await Case("policy 30", 31, policies: ["""{"delivery-limit":30}"""]);
        await Case("policy -1", Cap, policies: ["""{"delivery-limit":-1}"""]);
        await Case("argument 2, policy 5", 3, argument: 2, policies: ["""{"delivery-limit":5}"""]);
        await Case("argument 5, policy 2", 3, argument: 5, policies: [two]);
        await Case("argument 2, policy -1", 3, argument: 2, policies: ["""{"delivery-limit":-1}"""]);
        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    async Task<(int Deliveries, uint Left, string LastCount)> RunAsync(int? argument, string[] policies, bool remove, bool policyFirst, int waitSeconds)
    {
        var queue = $"q-{Guid.NewGuid():N}";
        async Task ApplyPoliciesAsync()
        {
            foreach (var definition in policies) await CtlAsync("set_policy", "--apply-to", "quorum_queues", queue, $"^{queue}$", definition);
            if (remove) await CtlAsync("clear_policy", queue);
        }

        if (policyFirst) await ApplyPoliciesAsync();
        await using (var channel = await _connection.CreateChannelAsync(new CreateChannelOptions(true, true)))
        {
            var arguments = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
            if (argument is { } limit) arguments["x-delivery-limit"] = limit;
            await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, arguments);
            await channel.BasicPublishAsync("", queue, true, new BasicProperties { Persistent = true }, "poison"u8.ToArray());
        }
        if (!policyFirst) await ApplyPoliciesAsync();
        if (waitSeconds > 0) await Task.Delay(TimeSpan.FromSeconds(waitSeconds));

        var deliveries = 0;
        var lastCount = "none";
        await using (var channel = await _connection.CreateChannelAsync())
        {
            await channel.BasicQosAsync(0, 1, false);
            var incoming = Channel.CreateUnbounded<(ulong Tag, string Count)>();
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (_, d) => await incoming.Writer.WriteAsync((d.DeliveryTag, d.BasicProperties.Headers is { } h && h.TryGetValue("x-delivery-count", out var c) ? $"{c}" : "none"));
            await channel.BasicConsumeAsync(queue, autoAck: false, consumer);
            while (deliveries < Cap)
            {
                using var quiet = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                try
                {
                    var (tag, count) = await incoming.Reader.ReadAsync(quiet.Token);
                    deliveries++;
                    lastCount = count;
                    // At the cap the message stays unacked; closing the channel puts it back.
                    if (deliveries < Cap) await channel.BasicRejectAsync(tag, requeue: true);
                }
                catch (OperationCanceledException) { break; }
            }
            await channel.CloseAsync();
        }

        await Task.Delay(1000);
        await using var check = await _connection.CreateChannelAsync();
        var left = (await check.QueueDeclarePassiveAsync(queue)).MessageCount;
        await check.QueueDeleteAsync(queue);
        return (deliveries, left, lastCount);
    }

    async Task CtlAsync(params string[] arguments)
    {
        var result = await _rabbit.ExecAsync(["rabbitmqctl", .. arguments]);
        Assert.True(result.ExitCode == 0, result.Stdout + result.Stderr);
    }
}

public sealed class V418(ITestOutputHelper output) : PolicyTests("4.1.8", output);
public sealed class V429(ITestOutputHelper output) : PolicyTests("4.2.9", output);
public sealed class V439(ITestOutputHelper output) : PolicyTests("4.3.9", output);
public sealed class V442(ITestOutputHelper output) : PolicyTests("4.4.2", output);
