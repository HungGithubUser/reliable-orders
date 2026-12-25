using System.Text;
using DotNet.Testcontainers.Builders;
using RabbitMQ.Client;
using Xunit;
using Xunit.Abstractions;
public class RabbitTests(ITestOutputHelper o) : Base(o), IAsyncLifetime
{
    public async Task InitializeAsync()
    {
        C = new ContainerBuilder().WithImage("rabbitmq:4.4.2-management").WithPortBinding(5672, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Server startup complete")).Build();
        await C.StartAsync();
    }
    public async Task DisposeAsync() => await C.DisposeAsync();
    const string Policy = "rabbitmqctl set_policy DLX \"^orders$\" '{\"dead-letter-exchange\":\"demo.dlx\",\"dead-letter-routing-key\":\"orders\"}' --apply-to queues";
    async Task<IConnection> Conn(string vh) => await new ConnectionFactory { HostName = "localhost", Port = C.GetMappedPublicPort(5672), UserName = "guest", Password = "guest", VirtualHost = vh }.CreateConnectionAsync();
    async Task Setup(IChannel ch, string q, string dlq, string type)
    {
        await ch.ExchangeDeclareAsync("demo.dlx", "direct", true); await ch.QueueDeclareAsync(dlq, true, false, false); await ch.QueueBindAsync(dlq, "demo.dlx", q);
        await ch.QueueDeclareAsync(q, true, false, false, new Dictionary<string, object?> { ["x-queue-type"] = type });
    }
    // rejects one message, tells where it went
    static async Task<string> Reject(IChannel ch, string q, string dlq)
    {
        await ch.BasicPublishAsync("", q, Encoding.UTF8.GetBytes("m"));
        BasicGetResult? g = null; for (var i = 0; i < 50 && g == null; i++) { g = await ch.BasicGetAsync(q, false); if (g == null) await Task.Delay(100); }
        await ch.BasicNackAsync(g!.DeliveryTag, false, false);
        for (var i = 0; i < 30; i++) { var d = await ch.BasicGetAsync(dlq, true); if (d != null) return "in the DLQ"; await Task.Delay(100); }
        return "LOST";
    }
    [Theory] [InlineData("classic")] [InlineData("quorum")]
    public async Task E_Policy(string type)
    {
        const string check = "rabbitmqctl list_queues name policy";
        await using var c = await Conn("/"); await using var ch = await c.CreateChannelAsync();
        await Setup(ch, "orders", "orders.dlq", type); await Setup(ch, "payments", "payments.dlq", type);
        Log($"RESULT {type} no policy: " + await Reject(ch, "orders", "orders.dlq"));
        await Sh(Policy); await Sh(Policy); await Task.Delay(1000); await Sh("rabbitmqctl list_policies"); await Sh(check);
        Log($"RESULT {type} policy, run twice: " + await Reject(ch, "orders", "orders.dlq"));
        // the name DLX is already used for another queue
        await Sh("rabbitmqctl clear_policy DLX"); await Sh("rabbitmqctl set_policy DLX '^payments$' '{\"dead-letter-exchange\":\"demo.dlx\",\"dead-letter-routing-key\":\"payments\"}' --apply-to queues"); await Task.Delay(1000);
        Log($"RESULT {type} payments before: " + await Reject(ch, "payments", "payments.dlq"));
        await Sh(Policy); await Task.Delay(1000); await Sh(check);
        Log($"RESULT {type} name DLX was in use: orders " + await Reject(ch, "orders", "orders.dlq") + ", payments " + await Reject(ch, "payments", "payments.dlq"));
        // another policy already applies, same priority
        await Sh("rabbitmqctl clear_policy DLX");
        foreach (var name in new[] { "AAA", "limits" })
        {
            await Sh($"rabbitmqctl set_policy {name} '^orders' '{{\"max-length\":100000}}' --apply-to queues"); await Sh(Policy); await Task.Delay(1000); await Sh(check);
            Log($"RESULT {type} with policy {name} of the same priority: " + await Reject(ch, "orders", "orders.dlq"));
            await Sh($"rabbitmqctl clear_policy {name}"); await Sh("rabbitmqctl clear_policy DLX");
        }
        await Sh("rabbitmqctl set_policy --priority 1 limits '^orders' '{\"max-length\":100000}' --apply-to queues"); await Sh(Policy); await Task.Delay(1000); await Sh(check);
        Log($"RESULT {type} with policy limits of priority 1: " + await Reject(ch, "orders", "orders.dlq"));
        // the queue is in another virtual host
        await Sh("rabbitmqctl add_vhost shop; rabbitmqctl set_permissions -p shop guest '.*' '.*' '.*'");
        await using var c2 = await Conn("shop"); await using var c2h = await c2.CreateChannelAsync(); await Setup(c2h, "orders", "orders.dlq", type);
        await Sh(Policy); await Task.Delay(1000); await Sh("rabbitmqctl list_queues -p shop name policy");
        Log($"RESULT {type} other virtual host, no -p: " + await Reject(c2h, "orders", "orders.dlq"));
        await Sh(Policy.Replace("set_policy", "set_policy -p shop")); await Task.Delay(1000); await Sh("rabbitmqctl list_queues -p shop name policy");
        Log($"RESULT {type} other virtual host, with -p: " + await Reject(c2h, "orders", "orders.dlq"));
    }
}
public class RedisTests(ITestOutputHelper o) : Base(o), IAsyncLifetime
{
    public async Task InitializeAsync()
    {
        C = new ContainerBuilder().WithImage("redis:8.12.2").WithWaitStrategy(Wait.ForUnixContainer().UntilCommandIsCompleted("redis-cli", "ping")).Build();
        await C.StartAsync();
    }
    public async Task DisposeAsync() => await C.DisposeAsync();
    [Fact]
    public async Task G_Trim()
    {
        await Sh("redis-cli DEL s; for i in 1 2 3 4 5 6 7 8 9 10; do redis-cli XADD s $i-0 n $i; done", false);
        await Sh("redis-cli XGROUP CREATE s live 0; redis-cli XGROUP CREATE s idle 0", false);
        await Sh("redis-cli XREADGROUP GROUP live c COUNT 10 STREAMS s '>' > /dev/null; redis-cli XACK s live 1-0 2-0 3-0 4-0 5-0 6-0 7-0 8-0 9-0 10-0", false);
        // the idle group read and acked 4, and never read the other 6
        await Sh("redis-cli XREADGROUP GROUP idle c COUNT 4 STREAMS s '>' > /dev/null; redis-cli XACK s idle 1-0 2-0 3-0 4-0", false);
        Log("RESULT trim ACKED with both groups: removed " + await Sh("redis-cli XTRIM s MAXLEN 2 ACKED") + ", left " + await Sh("redis-cli XLEN s"));
        Log("RESULT pending of the idle group: " + await Sh("redis-cli XPENDING s idle | head -1"));
        await Sh("redis-cli XINFO GROUPS s");
        await Sh("redis-cli COPY s s2");
        await Sh("redis-cli XGROUP DESTROY s idle");
        Log("RESULT trim ACKED after the destroy: removed " + await Sh("redis-cli XTRIM s MAXLEN 2 ACKED") + ", left " + await Sh("redis-cli XLEN s"));
        // corrected: lag was 6, so read and ack those first, then destroy
        await Sh("redis-cli XINFO GROUPS s2"); await Sh("redis-cli XREADGROUP GROUP idle c COUNT 100 STREAMS s2 '>' | grep -c -- -0; redis-cli XACK s2 idle 5-0 6-0 7-0 8-0 9-0 10-0"); await Sh("redis-cli XGROUP DESTROY s2 idle");
        Log("RESULT corrected, all 10 were handled before the trim: removed " + await Sh("redis-cli XTRIM s2 MAXLEN 2 ACKED"));
        Log("RESULT wrong group name: " + await Sh("redis-cli XGROUP DESTROY s idel"));
        await Sh("redis-cli DEL z; for i in 1 2 3 4 5; do redis-cli XADD z $i-0 n $i; done", false);
        Log("RESULT no group at all, trim ACKED: removed " + await Sh("redis-cli XTRIM z MAXLEN 2 ACKED") + ", left " + await Sh("redis-cli XLEN z"));
    }
}
