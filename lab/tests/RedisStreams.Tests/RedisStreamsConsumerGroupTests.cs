using System.Collections.Concurrent;
using System.Diagnostics;
using StackExchange.Redis;
using Testcontainers.Redis;
using Xunit.Abstractions;

namespace RedisStreams.Tests;

// Redis Streams consumer groups with StackExchange.Redis 3.5.15 on the official redis:8.12.2-alpine image.
// What happens to a message whose consumer does its side effect and then dies before XACK?
// 1. Crash before XACK: another consumer reading with ">" polls while a recovery worker runs XAUTOCLAIM (min-idle 3 s).
// 2. A poison message: every claimer crashes before XACK; 25 XAUTOCLAIM rounds, then a hand-made dead-letter step.
// 3. A slow consumer that is alive but slower than the min-idle-time: XAUTOCLAIM takes the message while it works.
//    The claimer is fast (acks first), or slow (the original acks first), or the slow consumer renews its claim
//    with XCLAIM JUSTID every 300 ms.
// 4. A consumer that restarts with the same name and reads its pending entries with ID "0".
// A "side effect" is a counter increment with a start and end time. A crash is: the consumer's own connection is
// disposed and it never calls XACK. Each test uses its own Redis database.
public sealed class RedisStreamsConsumerGroupTests(RedisStreamsConsumerGroupTests.RedisFixture redis, ITestOutputHelper output)
    : IClassFixture<RedisStreamsConsumerGroupTests.RedisFixture>
{
    public const string Image = "redis:8.12.2-alpine";

    public sealed class RedisFixture : IAsyncLifetime
    {
        public readonly RedisContainer Container = new RedisBuilder(Image).Build();
        public ConnectionMultiplexer Mux = null!;
        public string Version = "";

        public async Task InitializeAsync()
        {
            await Container.StartAsync();
            Mux = await ConnectionMultiplexer.ConnectAsync(Container.GetConnectionString());
            var r = await Container.ExecAsync(["redis-server", "--version"]);
            Version = r.Stdout.Trim();
        }

        public async Task DisposeAsync() { await Mux.DisposeAsync(); await Container.DisposeAsync(); }

        // A separate connection, for a consumer that will "crash" (its connection is disposed).
        public Task<ConnectionMultiplexer> NewConnection() => ConnectionMultiplexer.ConnectAsync(Container.GetConnectionString());
    }

    const string Group = "g";

    record Effect(string Consumer, long StartMs, long EndMs);

    void Log(string s) => output.WriteLine(s);

    static readonly string ClientVersion = (typeof(ConnectionMultiplexer).Assembly
        .GetCustomAttributes(typeof(System.Reflection.AssemblyInformationalVersionAttribute), false)
        .FirstOrDefault() as System.Reflection.AssemblyInformationalVersionAttribute)?.InformationalVersion.Split('+')[0] ?? "?";

    static async Task<StreamPendingMessageInfo[]> Pending(IDatabase db, RedisKey key) =>
        await db.StreamPendingMessagesAsync(key, Group, 10, RedisValue.Null);

    static string Describe(StreamPendingMessageInfo[] p) =>
        p.Length == 0 ? "PEL empty" : string.Join("; ", p.Select(e => $"owner={e.ConsumerName} deliveries={e.DeliveryCount} idle={e.IdleTimeInMilliseconds} ms"));

    async Task<IDatabase> Fresh(int dbIndex, RedisKey key)
    {
        var db = redis.Mux.GetDatabase(dbIndex);
        await db.KeyDeleteAsync(key);
        await db.StreamCreateConsumerGroupAsync(key, Group, "0", createStream: true);
        Log($"Server: {redis.Version}; client StackExchange.Redis {ClientVersion}");
        return db;
    }

    // Redis measures idle time with its wall clock (gettimeofday). The WSL2 VM that runs Docker here steps its wall clock
    // forward now and then (seen: 1 to 3 s steps, a few per minute), which makes a pending message look older than it is.
    // So each timing-sensitive attempt compares Redis TIME with the test's Stopwatch. If they differ by more than 100 ms,
    // the attempt is logged as discarded and run again (at most 3 attempts), pass or fail. Assertions are not relaxed.
    async Task WithStableServerClock(string name, Func<Task> attempt)
    {
        var server = redis.Mux.GetServer(redis.Mux.GetEndPoints()[0]);
        for (var i = 1; i <= 3; i++)
        {
            var sw = Stopwatch.StartNew();
            var t0 = await server.TimeAsync();
            Exception? failure = null;
            try { await attempt(); } catch (Exception e) { failure = e; }
            var t1 = await server.TimeAsync();
            var serverMs = (long)(t1 - t0).TotalMilliseconds;
            var stopwatchMs = sw.ElapsedMilliseconds;
            if (Math.Abs(serverMs - stopwatchMs) <= 100)
            {
                Log($"Clock check {name}: Redis server clock moved {serverMs} ms, Stopwatch {stopwatchMs} ms (attempt {i})");
                if (failure != null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
                return;
            }
            Log($"Discarded attempt {i} of {name}: Redis server clock moved {serverMs} ms while the Stopwatch moved {stopwatchMs} ms" +
                (failure == null ? " (it passed)" : $" (it failed: {failure.Message.Split('\n')[0].Trim()})"));
        }
        throw new InvalidOperationException($"{name}: the Redis server clock jumped in 3 attempts in a row");
    }

    // Consumer A reads one message with ">", does its side effect, then crashes (connection disposed, no XACK).
    async Task<RedisValue> ReadAndCrash(int dbIndex, RedisKey key, ConcurrentBag<Effect> effects, Stopwatch clock)
    {
        await using var a = await redis.NewConnection();
        var entries = await a.GetDatabase(dbIndex).StreamReadGroupAsync(key, Group, "A", ">", 1);
        Assert.Single(entries);
        effects.Add(new Effect("A", clock.ElapsedMilliseconds, clock.ElapsedMilliseconds));
        return entries[0].Id;
    }

    [Fact]
    public Task CrashBeforeAck_StaysInPel_UntilXAutoClaim() => WithStableServerClock(nameof(CrashBeforeAck_StaysInPel_UntilXAutoClaim), CrashBeforeAck);

    async Task CrashBeforeAck()
    {
        const int dbIndex = 1;
        const long minIdle = 3000;
        RedisKey key = "orders";
        var db = await Fresh(dbIndex, key);
        await db.StreamAddAsync(key, "order", "order-1");

        var effects = new ConcurrentBag<Effect>();
        var clock = Stopwatch.StartNew();
        var id = await ReadAndCrash(dbIndex, key, effects, clock);
        Log($"A read {id} with >, did its side effect and crashed before XACK at {clock.ElapsedMilliseconds} ms");

        // B reads with ">" every 100 ms. C runs XAUTOCLAIM every 100 ms. Every second, a PEL snapshot.
        var bGot = 0;
        var bReads = 0;
        var claimAttempts = 0;
        long claimedAt = -1;
        StreamEntry[] claimed = [];
        long nextSnapshot = 1000;
        while (claimedAt < 0 && clock.ElapsedMilliseconds < 10_000)
        {
            bGot += (await db.StreamReadGroupAsync(key, Group, "B", ">", 10)).Length;
            bReads++;
            var r = await db.StreamAutoClaimAsync(key, Group, "C", minIdle, "0-0", 10);
            claimAttempts++;
            if (r.ClaimedEntries.Length > 0) { claimedAt = clock.ElapsedMilliseconds; claimed = r.ClaimedEntries; break; }
            if (clock.ElapsedMilliseconds >= nextSnapshot)
            {
                Log($"At {clock.ElapsedMilliseconds} ms: {Describe(await Pending(db, key))}; B got {bGot} from {bReads} reads with >");
                nextSnapshot += 1000;
            }
            await Task.Delay(100);
        }
        Assert.True(claimedAt >= 0, "XAUTOCLAIM never claimed the message");
        Log($"C claimed {claimed.Single().Id} at {claimedAt} ms after {claimAttempts} XAUTOCLAIM calls (min-idle-time {minIdle} ms); {claimAttempts - 1} calls returned nothing");
        var afterClaim = await Pending(db, key);
        Log($"After the claim: {Describe(afterClaim)}");
        Assert.Equal("C", afterClaim.Single().ConsumerName.ToString());
        Assert.Equal(2, afterClaim.Single().DeliveryCount);
        Assert.Equal(0, bGot);

        var consumers = await db.StreamConsumerInfoAsync(key, Group);
        Log("Consumers: " + string.Join("; ", consumers.OrderBy(c => c.Name).Select(c => $"{c.Name} pending={c.PendingMessageCount}")));

        effects.Add(new Effect("C", clock.ElapsedMilliseconds, clock.ElapsedMilliseconds));
        var ack = await db.StreamAcknowledgeAsync(key, Group, id);
        var bAfter = (await db.StreamReadGroupAsync(key, Group, "B", ">", 10)).Length;
        Log($"C did the side effect, XACK returned {ack}; {Describe(await Pending(db, key))}; B with > afterwards got {bAfter}");
        Log($"Side effects in total: {effects.Count} ({string.Join(", ", effects.OrderBy(e => e.StartMs).Select(e => $"{e.Consumer} at {e.StartMs} ms"))})");
        Assert.Equal(1, ack);
        Assert.Equal(2, effects.Count);
        Assert.Empty(await Pending(db, key));
        Assert.Equal(0, bAfter);
    }

    [Fact]
    public Task PoisonMessage_DeliveryCountGrows_NoDeadLetter() => WithStableServerClock(nameof(PoisonMessage_DeliveryCountGrows_NoDeadLetter), PoisonMessage);

    async Task PoisonMessage()
    {
        const int dbIndex = 2;
        const long minIdle = 200;
        const int rounds = 25;
        RedisKey key = "orders";
        RedisKey dead = "orders:dead";
        var db = await Fresh(dbIndex, key);
        await db.KeyDeleteAsync(dead);
        await db.StreamAddAsync(key, "order", "poison-1");

        var effects = new ConcurrentBag<Effect>();
        var clock = Stopwatch.StartNew();
        var id = await ReadAndCrash(dbIndex, key, effects, clock);

        // Each round: wait until XAUTOCLAIM hands it to worker w{i % 3}, do the side effect, crash (no XACK).
        var counts = new List<int>();
        var claimTimes = new List<long>();
        for (var i = 0; i < rounds; i++)
        {
            StreamAutoClaimResult r;
            do { await Task.Delay(20); r = await db.StreamAutoClaimAsync(key, Group, $"w{i % 3}", minIdle, "0-0", 10); }
            while (r.ClaimedEntries.Length == 0 && clock.ElapsedMilliseconds < 30_000);
            Assert.Single(r.ClaimedEntries);
            claimTimes.Add(clock.ElapsedMilliseconds);
            effects.Add(new Effect($"w{i % 3}", clock.ElapsedMilliseconds, clock.ElapsedMilliseconds));
            counts.Add((await Pending(db, key)).Single().DeliveryCount);
        }
        var gaps = claimTimes.Zip(claimTimes.Skip(1), (x, y) => y - x).ToList();
        Log($"Poison message {id}: {rounds} XAUTOCLAIM rounds in {claimTimes[^1]} ms, min-idle-time {minIdle} ms");
        Log($"Delivery counts after each claim: {string.Join(" ", counts)}");
        Log($"Time between claims: min {gaps.Min()} ms, max {gaps.Max()} ms");
        var keys = redis.Mux.GetServer(redis.Mux.GetEndPoints()[0]).Keys(dbIndex).Select(k => k.ToString()).OrderBy(k => k).ToList();
        Log($"After {rounds + 1} side effects: stream length {await db.StreamLengthAsync(key)}, {Describe(await Pending(db, key))}; keys in the database: {string.Join(", ", keys)}");
        Assert.Equal(Enumerable.Range(2, rounds), counts);
        Assert.Equal(1, await db.StreamLengthAsync(key));
        Assert.Equal(new[] { "orders" }, keys);
        Assert.Equal(rounds + 1, effects.Count);

        // A hand-made dead-letter step: claim, look at the delivery count, and past a limit, copy the entry to
        // another stream and XACK it in one MULTI/EXEC instead of processing it.
        const int maxDeliveries = 26;
        var claim = await db.StreamAutoClaimAsync(key, Group, "w-dlq", 0, "0-0", 10);
        var entry = claim.ClaimedEntries.Single();
        var deliveries = (await Pending(db, key)).Single().DeliveryCount;
        Assert.True(deliveries > maxDeliveries);
        var tx = db.CreateTransaction();
        var added = tx.StreamAddAsync(dead, [.. entry.Values, new NameValueEntry("source-id", entry.Id), new NameValueEntry("deliveries", deliveries)]);
        var acked = tx.StreamAcknowledgeAsync(key, Group, entry.Id);
        Assert.True(await tx.ExecuteAsync());
        var deadEntry = (await db.StreamRangeAsync(dead)).Single();
        Log($"Dead-letter step: delivery count {deliveries} > {maxDeliveries}; XADD {dead} returned {await added}, XACK returned {await acked}; " +
            $"{Describe(await Pending(db, key))}; {dead} entry: {string.Join(" ", deadEntry.Values.Select(v => $"{v.Name}={v.Value}"))}");
        Assert.Equal(1, await acked);
        Assert.Empty(await Pending(db, key));
        Assert.Equal(rounds + 1, effects.Count);
    }

    public enum SlowCase { ClaimerAcksFirst, OriginalAcksFirst, OriginalRenewsClaim }

    [Theory]
    [InlineData(SlowCase.ClaimerAcksFirst)]
    [InlineData(SlowCase.OriginalAcksFirst)]
    [InlineData(SlowCase.OriginalRenewsClaim)]
    public Task SlowConsumer_XAutoClaimTakesItWhileItWorks(SlowCase slowCase) => WithStableServerClock($"SlowConsumer {slowCase}", () => SlowConsumer(slowCase));

    async Task SlowConsumer(SlowCase slowCase)
    {
        var dbIndex = 3 + (int)slowCase;
        const long minIdle = 1000;
        const int slowWorkMs = 3000;
        var claimerWorkMs = slowCase == SlowCase.OriginalAcksFirst ? 3000 : 500;
        RedisKey key = "orders";
        var db = await Fresh(dbIndex, key);
        await db.StreamAddAsync(key, "order", "order-1");

        var effects = new ConcurrentBag<Effect>();
        var clock = Stopwatch.StartNew();
        var entries = await db.StreamReadGroupAsync(key, Group, "A", ">", 1);
        var id = entries.Single().Id;
        using var done = new CancellationTokenSource();

        // A: alive and slow. Side effect from 0 to 3000 ms, then XACK.
        var renewals = 0;
        var slow = Task.Run(async () =>
        {
            var start = clock.ElapsedMilliseconds;
            if (slowCase == SlowCase.OriginalRenewsClaim)
            {
                while (clock.ElapsedMilliseconds - start < slowWorkMs)
                {
                    await Task.Delay(300);
                    // XCLAIM to itself with min-idle-time 0 and JUSTID: resets the idle time, no delivery count increment.
                    var renewed = await db.StreamClaimIdsOnlyAsync(key, Group, "A", 0, [id]);
                    Assert.Single(renewed);
                    renewals++;
                }
            }
            else await Task.Delay(slowWorkMs);
            effects.Add(new Effect("A", start, clock.ElapsedMilliseconds));
            var before = await Pending(db, key);
            var ack = await db.StreamAcknowledgeAsync(key, Group, id);
            return (AckAt: clock.ElapsedMilliseconds, Ack: ack, PelBefore: before, PelAfter: Describe(await Pending(db, key)));
        });

        // C: XAUTOCLAIM every 100 ms until it gets the message or A is done.
        var attempts = 0;
        var claimer = Task.Run(async () =>
        {
            while (!slow.IsCompleted)
            {
                var r = await db.StreamAutoClaimAsync(key, Group, "C", minIdle, "0-0", 10);
                attempts++;
                if (r.ClaimedEntries.Length > 0)
                {
                    var claimedAt = clock.ElapsedMilliseconds;
                    var pel = Describe(await Pending(db, key));
                    await Task.Delay(claimerWorkMs);
                    effects.Add(new Effect("C", claimedAt, clock.ElapsedMilliseconds));
                    var ack = await db.StreamAcknowledgeAsync(key, Group, id);
                    return ((long ClaimedAt, string Pel, long AckAt, long Ack)?)(claimedAt, pel, clock.ElapsedMilliseconds, ack);
                }
                await Task.Delay(100);
            }
            return null;
        });

        (long AckAt, long Ack, StreamPendingMessageInfo[] PelBefore, string PelAfter) a;
        try { a = await slow; }
        finally { try { await claimer; } catch { } } // never leave the claimer running into the next attempt
        var c = await claimer;
        var ordered = effects.OrderBy(e => e.StartMs).ToList();
        var overlap = ordered.Count == 2 && ordered[1].StartMs < ordered[0].EndMs;
        Log($"Slow consumer, {slowCase}: min-idle-time {minIdle} ms, A works {slowWorkMs} ms, C works {claimerWorkMs} ms");
        if (c is { } cc) Log($"  C claimed at {cc.ClaimedAt} ms ({attempts} XAUTOCLAIM calls), PEL then: {cc.Pel}; C XACK at {cc.AckAt} ms returned {cc.Ack}");
        else Log($"  C never claimed it ({attempts} XAUTOCLAIM calls); A renewed its claim {renewals} times");
        Log($"  PEL just before A's XACK: {Describe(a.PelBefore)}");
        Log($"  A XACK at {a.AckAt} ms returned {a.Ack}; PEL after A's XACK: {a.PelAfter}");
        Log($"  Side effects: {effects.Count} ({string.Join(", ", ordered.Select(e => $"{e.Consumer} {e.StartMs} to {e.EndMs} ms"))}); overlapping: {overlap}");
        Log($"  End: {Describe(await Pending(db, key))}");

        Assert.Empty(await Pending(db, key));
        switch (slowCase)
        {
            case SlowCase.ClaimerAcksFirst:
                Assert.NotNull(c);
                Assert.Equal(2, effects.Count);
                Assert.True(overlap);
                Assert.Equal(1, c!.Value.Ack);
                Assert.Equal(0, a.Ack);
                break;
            case SlowCase.OriginalAcksFirst:
                Assert.NotNull(c);
                Assert.Equal(2, effects.Count);
                Assert.True(overlap);
                Assert.Equal("C", a.PelBefore.Single().ConsumerName.ToString());
                Assert.Equal(2, a.PelBefore.Single().DeliveryCount);
                Assert.Equal(1, a.Ack);
                Assert.Equal(0, c!.Value.Ack);
                break;
            case SlowCase.OriginalRenewsClaim:
                Assert.Null(c);
                Assert.Single(effects);
                Assert.Equal("A", a.PelBefore.Single().ConsumerName.ToString());
                Assert.Equal(1, a.PelBefore.Single().DeliveryCount);
                Assert.Equal(1, a.Ack);
                break;
        }
    }

    [Fact]
    public async Task RestartWithSameName_ReadsOwnPendingWithIdZero()
    {
        const int dbIndex = 7;
        RedisKey key = "orders";
        var db = await Fresh(dbIndex, key);
        await db.StreamAddAsync(key, "order", "order-1");
        await db.StreamAddAsync(key, "order", "order-2");

        // First life: A reads both, acks order-1, crashes before acking order-2.
        RedisValue second;
        await using (var first = await redis.NewConnection())
        {
            var adb = first.GetDatabase(dbIndex);
            var got = await adb.StreamReadGroupAsync(key, Group, "A", ">", 10);
            Assert.Equal(2, got.Length);
            await adb.StreamAcknowledgeAsync(key, Group, got[0].Id);
            second = got[1].Id;
        }
        Log($"A read 2 with >, acked the first, crashed before acking {second}: {Describe(await Pending(db, key))}");

        // Second life, same name "A", new connection.
        await using var restarted = await redis.NewConnection();
        var rdb = restarted.GetDatabase(dbIndex);
        var newOnes = await rdb.StreamReadGroupAsync(key, Group, "A", ">", 10);
        Log($"Restarted A with >: {newOnes.Length} entries");
        var history = await rdb.StreamReadGroupAsync(key, Group, "A", "0", 10);
        var afterFirst = (await Pending(db, key)).Single().DeliveryCount;
        Log($"Restarted A with 0: {string.Join(", ", history.Select(e => $"{e.Id} {e.Values[0].Value}"))}; {Describe(await Pending(db, key))}");
        var again = await rdb.StreamReadGroupAsync(key, Group, "A", "0", 10);
        var afterSecond = (await Pending(db, key)).Single().DeliveryCount;
        var otherName = await rdb.StreamReadGroupAsync(key, Group, "A2", "0", 10);
        Log($"Restarted A with 0 again: {again.Length} entries; {Describe(await Pending(db, key))}; a new name A2 with 0: {otherName.Length} entries");
        var ack = await rdb.StreamAcknowledgeAsync(key, Group, second);
        var empty = await rdb.StreamReadGroupAsync(key, Group, "A", "0", 10);
        Log($"XACK returned {ack}; A with 0 afterwards: {empty.Length} entries");

        Assert.Empty(newOnes);
        Assert.Equal(second, history.Single().Id);
        Assert.Single(again);
        Assert.Equal(2, afterFirst);
        Assert.Equal(3, afterSecond);
        Assert.Empty(otherName);
        Assert.Equal(1, ack);
        Assert.Empty(empty);
    }
}
