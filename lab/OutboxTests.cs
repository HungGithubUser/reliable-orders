using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace D43b.Frozen;

// Questions A2 and A3. Orders through the EF Core outbox while the broker is frozen (docker pause). Every host has its own
// database and queue; they share the broker and the freeze.
public abstract class OutboxBase : IAsyncLifetime
{
    protected readonly RabbitMqContainer Rabbit = Containers.Rabbit();
    protected readonly PostgreSqlContainer Postgres = Containers.Postgres();
    readonly List<IHost> _hosts = [];
    public Task InitializeAsync() => Task.WhenAll(Rabbit.StartAsync(), Postgres.StartAsync());
    public async Task DisposeAsync()
    {
        foreach (var host in _hosts) host.Dispose();
        await Rabbit.DisposeAsync();
        await Postgres.DisposeAsync();
    }

    // Started and warmed up: one order has gone all the way.
    protected async Task<(IHost Host, string Db)> StartAsync(string name, bool confirms)
    {
        var db = await Shop.NewDatabaseAsync(Postgres.GetConnectionString(), name);
        var host = Shop.BuildHost(name, db, Rabbit.GetConnectionString(), confirms);
        _hosts.Add(host);
        await host.StartAsync();
        var id = Guid.NewGuid();
        await Shop.PlaceOrderAsync(host, id);
        var got = await Shop.ReceiveAsync(Rabbit.GetConnectionString(), name, [id], 30);
        Assert.Equal(1, got.GetValueOrDefault(id));
        return (host, db);
    }
}

public sealed class WaitAsyncTests(ITestOutputHelper output) : OutboxBase
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WaitAsync_5s_while_the_broker_is_frozen(bool kill)
    {
        var limit = TimeSpan.FromSeconds(5);
        var amqp = Rabbit.GetConnectionString();
        var a = await StartAsync("wait_confirms", true);
        var b = await StartAsync("nowait_confirms", true);
        var c = await StartAsync("wait_noconfirms", false);
        var healthy = await Call.TimeAsync(() => Shop.PlaceOrderAsync(a.Host, Guid.NewGuid(), limit));

        await Rabbit.PauseAsync();
        var clock = Stopwatch.StartNew();
        Guid idA = Guid.NewGuid(), idB = Guid.NewGuid(), idC = Guid.NewGuid();
        double? underlyingEnd = null;
        Task? underlying = null;
        var callA = Call.TimeAsync(() => Shop.PlaceOrderAsync(a.Host, idA, limit, save =>
        {
            underlying = save;
            save.ContinueWith(_ => underlyingEnd = clock.Elapsed.TotalSeconds, TaskScheduler.Default);
        }));
        var callB = Call.TimeAsync(() => Shop.PlaceOrderAsync(b.Host, idB));
        var callC = Call.TimeAsync(() => Shop.PlaceOrderAsync(c.Host, idC, limit));
        await Task.WhenAll(callA, callC);
        await Task.Delay(TimeSpan.FromSeconds(30) - clock.Elapsed);
        var saved = (A: await Shop.SavedAsync(a.Db, [idA]), B: await Shop.SavedAsync(b.Db, [idB]), C: await Shop.SavedAsync(c.Db, [idC]));
        var outbox = (A: await Shop.OutboxAsync(a.Db), B: await Shop.OutboxAsync(b.Db), C: await Shop.OutboxAsync(c.Db));
        var endedWhileFrozen = underlyingEnd;

        if (kill) { await Containers.KillAsync(Rabbit); await Rabbit.StartAsync(); }
        else await Rabbit.UnpauseAsync();
        var back = clock.Elapsed.TotalSeconds;
        var gotA = (await Shop.ReceiveAsync(amqp, "wait_confirms", [idA], 90)).GetValueOrDefault(idA);
        var gotB = (await Shop.ReceiveAsync(amqp, "nowait_confirms", [idB], 90)).GetValueOrDefault(idB);
        var gotC = (await Shop.ReceiveAsync(amqp, "wait_noconfirms", [idC], kill ? 10 : 90)).GetValueOrDefault(idC);
        await callB.WaitAsync(TimeSpan.FromMinutes(10));
        var end = underlyingEnd;
        var outboxEnd = await Shop.OutboxAsync(a.Db);

        var how = kill ? "killed and restarted" : "unfrozen";
        output.WriteLine($"RESULT {how}, broker back at {back:0.0} s; healthy call with WaitAsync: {healthy}");
        output.WriteLine($"RESULT {how}, confirms on, WaitAsync(5 s): {await callA}; saved {saved.A}, outbox rows while frozen {outbox.A}; the call itself ended at {end:0.0} s ({underlying!.Status}); arrived {gotA}x; outbox rows at the end {outboxEnd}");
        output.WriteLine($"RESULT {how}, control confirms on, no WaitAsync: {await callB}; saved {saved.B}, outbox rows while frozen {outbox.B}; arrived {gotB}x");
        output.WriteLine($"RESULT {how}, control confirms off, WaitAsync(5 s): {await callC}; saved {saved.C}, outbox rows while frozen {outbox.C}; arrived {gotC}x");

        Assert.Null(healthy.Error);
        Assert.InRange(healthy.Seconds, 0, 1);
        Assert.IsType<TimeoutException>((await callA).Error);
        Assert.InRange((await callA).Seconds, 4.9, 6);
        Assert.Null(endedWhileFrozen);
        Assert.Equal((1L, 1L, 1L), saved);
        Assert.Equal((1L, 1L, 0L), outbox);
        Assert.Equal(1, gotA);
        Assert.Equal(0, outboxEnd);
        Assert.InRange((await callB).Seconds, 29, back + 5);
        Assert.Null((await callC).Error);
        Assert.InRange((await callC).Seconds, 0, 1);
    }
}

public sealed class SimultaneousTests(ITestOutputHelper output) : OutboxBase
{
    [Fact]
    public async Task Five_orders_at_the_same_time_and_one_30s_later()
    {
        var on = await StartAsync("five_confirms", true);
        var off = await StartAsync("five_noconfirms", false);

        static Guid[] Ids(int n) => Enumerable.Range(0, n).Select(_ => Guid.NewGuid()).ToArray();
        static Task<Call[]> Place(IHost host, Guid[] ids) => Task.WhenAll(ids.Select(id => Call.TimeAsync(() => Shop.PlaceOrderAsync(host, id))));
        static string Show(IEnumerable<Call> calls) => string.Join(" / ", calls.Select(c => $"{c.Seconds:0.0} s{(c.Error is null ? "" : " " + c.Error.GetType().Name)}"));

        var healthy = await Place(on.Host, Ids(5));

        await Rabbit.PauseAsync();
        Guid[] five = Ids(5), later = Ids(1), control = Ids(5);
        var fiveCalls = Place(on.Host, five);
        var controlCalls = await Place(off.Host, control);
        await Task.Delay(TimeSpan.FromSeconds(30));
        var laterCall = Place(on.Host, later);
        await Task.Delay(TimeSpan.FromSeconds(5));
        var all = five.Concat(later).ToArray();
        var saved = await Shop.SavedAsync(on.Db, all);
        var outbox = await Shop.OutboxAsync(on.Db);
        await Task.WhenAll(fiveCalls, laterCall).WaitAsync(TimeSpan.FromMinutes(12));

        await Rabbit.UnpauseAsync();
        var got = await Shop.ReceiveAsync(Rabbit.GetConnectionString(), "five_confirms", all, 120);
        output.WriteLine($"RESULT healthy, confirms on, 5 at once: {Show(healthy)}");
        output.WriteLine($"RESULT frozen, confirms off, 5 at once: {Show(controlCalls)}");
        output.WriteLine($"RESULT frozen, confirms on, 5 at once: {Show(await fiveCalls)}");
        output.WriteLine($"RESULT frozen, confirms on, 1 more 30 s later: {Show(await laterCall)}");
        output.WriteLine($"RESULT frozen, confirms on: {saved} of 6 saved and {outbox} outbox rows 35 s into the freeze; {all.Count(got.ContainsKey)} of 6 arrived after the unfreeze, {all.Sum(i => got.GetValueOrDefault(i))} copies");

        Assert.All(healthy.Concat(controlCalls), c => { Assert.Null(c.Error); Assert.InRange(c.Seconds, 0, 1); });
        Assert.All(await fiveCalls, c => Assert.InRange(c.Seconds, 180, 300));
        Assert.All(await laterCall, c => Assert.InRange(c.Seconds, 150, 270));
        Assert.Equal(6, saved);
        Assert.Equal(6, outbox);
        Assert.All(all, id => Assert.True(got.ContainsKey(id)));
    }
}
