using StackExchange.Redis;
using Testcontainers.Redis;

namespace SourceClaims;

// Three messages are in the stream before the group exists. Does the group ever get them?
public sealed class StreamGroupTests(ITestOutputHelper output)
{
    [Fact]
    public async Task Create_a_group_with_and_without_a_position()
    {
        await using var redis = new RedisBuilder("redis:8.12.2-alpine").Build();
        await redis.StartAsync();
        await using var mux = await ConnectionMultiplexer.ConnectAsync(redis.GetConnectionString());
        var db = mux.GetDatabase();
        for (var run = 1; run <= 3; run++)
            foreach (var position in new[] { null, "0" })
            {
                var key = $"orders-{run}-{position ?? "none"}";
                for (var i = 1; i <= 3; i++) await db.StreamAddAsync(key, "order", i);
                if (position is null) await db.StreamCreateConsumerGroupAsync(key, "g"); else await db.StreamCreateConsumerGroupAsync(key, "g", position);
                var old = 0;
                for (var i = 0; i < 20; i++) { old += (await db.StreamReadGroupAsync(key, "g", "c1", ">")).Length; await Task.Delay(50); }
                var pending = (await db.StreamPendingAsync(key, "g")).PendingMessageCount;
                var claimed = (await db.StreamAutoClaimAsync(key, "g", "c2", 0, "0-0")).ClaimedEntries.Length;
                await db.StreamAddAsync(key, "order", 4);
                var later = await db.StreamReadGroupAsync(key, "g", "c1", ">");
                output.WriteLine($"RESULT run {run} position={position ?? "(none)"}: old messages delivered={old}, pending={pending}, XAUTOCLAIM got={claimed}, in stream={await db.StreamLengthAsync(key)}, message added later delivered={later.Length}");
                Assert.Equal(position is null ? 0 : 3, old); Assert.Equal(old, pending); Assert.Equal(old, claimed); Assert.Single(later);
            }
    }
}
