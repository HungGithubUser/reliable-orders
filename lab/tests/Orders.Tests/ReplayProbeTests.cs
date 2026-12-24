using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class ReplayProbeTests(Infrastructure infra)
{
    private static readonly DateTimeOffset Now = DateTimeOffset.UtcNow;
    private static string Placed(Guid o) => EventSerializer.Serialize(new OrderPlaced(o, "c-1", 10m, Now));
    private static string Paid(Guid o) => EventSerializer.Serialize(new OrderPaid(o, "pay-1", Now));

    private async Task<Guid> ParkAsync(Guid order, string type, string payload)
    {
        var id = Guid.NewGuid();
        await infra.ExecuteAsync("insert into dead_letters (message_id, type, payload, error, entity_key) values ($1, $2, $3, 'boom', $4)", id, type, payload, order.ToString());
        return id;
    }
    private Task<long> OpenAsync(Guid o) => CountAsync("select count(*) from dead_letters where entity_key = $1 and resolved_at is null", o.ToString());
    private Task<long> ProcessedAsync(Guid id) => CountAsync("select count(*) from processed_messages where message_id = $1", id);
    private async Task<long> CountAsync(string sql, object arg) => await infra.CountAsync(sql, arg);
    private Task CloseAsync(Guid o) => infra.ExecuteAsync("update dead_letters set resolved_at = now() where resolved_at is null and entity_key = $1", o.ToString());

    [Fact]
    public async Task Order_placed_never_parked_stops_and_loses_nothing()
    {
        var p = new OrderSummaryProjector(infra.Db); var r = new DeadLetterReplayer(infra.Db, p); var o = Guid.NewGuid();
        var paid = await ParkAsync(o, nameof(OrderPaid), Paid(o));
        var result = await r.ReplayAsync(o.ToString(), default);
        Assert.Equal((0, (Guid?)paid), (result.Replayed, result.StoppedAt));
        Assert.Equal(1, await OpenAsync(o)); Assert.Equal(0, await ProcessedAsync(paid));
        await p.HandleAsync(Guid.NewGuid(), nameof(OrderPlaced), Placed(o), default);
        Assert.Equal(new ReplayResult(1, null, null), await r.ReplayAsync(o.ToString(), default));
        Assert.Equal("Paid", (await p.GetAsync(o, default))!.Status);
    }

    [Fact]
    public async Task Malformed_order_placed_stops_and_loses_nothing()
    {
        var p = new OrderSummaryProjector(infra.Db); var r = new DeadLetterReplayer(infra.Db, p); var o = Guid.NewGuid();
        var paid = await ParkAsync(o, nameof(OrderPaid), Paid(o));
        var placed = await ParkAsync(o, nameof(OrderPlaced), "not json");
        var result = await r.ReplayAsync(o.ToString(), default);
        Assert.Equal((0, (Guid?)placed), (result.Replayed, result.StoppedAt));
        Assert.Equal(2, await OpenAsync(o));
        Assert.Equal(0, await ProcessedAsync(paid)); Assert.Equal(0, await ProcessedAsync(placed));
        await CloseAsync(o);
    }

    [Fact]
    public async Task Malformed_message_between_them_still_stops_the_replay()
    {
        var p = new OrderSummaryProjector(infra.Db); var r = new DeadLetterReplayer(infra.Db, p); var o = Guid.NewGuid();
        await ParkAsync(o, nameof(OrderPaid), Paid(o));
        var bad = await ParkAsync(o, nameof(OrderPaid), "not json");
        await ParkAsync(o, nameof(OrderPlaced), Placed(o));
        var result = await r.ReplayAsync(o.ToString(), default);
        Assert.Equal((2, (Guid?)bad), (result.Replayed, result.StoppedAt));
        Assert.Equal("Paid", (await p.GetAsync(o, default))!.Status);
        Assert.Equal(1, await OpenAsync(o));
        await CloseAsync(o);
    }

    [Fact]
    public async Task Two_replays_at_once_apply_each_event_once()
    {
        for (var i = 0; i < 100; i++)
        {
            var p = new OrderSummaryProjector(infra.Db); var o = Guid.NewGuid();
            var paid = await ParkAsync(o, nameof(OrderPaid), Paid(o));
            var placed = await ParkAsync(o, nameof(OrderPlaced), Placed(o));
            var results = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(() => new DeadLetterReplayer(infra.Db, p).ReplayAsync(o.ToString(), default))));
            Assert.All(results, x => Assert.True(x.StoppedAt is null, $"round {i}: {x}"));
            Assert.Equal("Paid", (await p.GetAsync(o, default))!.Status);
            Assert.Equal(0, await OpenAsync(o));
            Assert.Equal(1, await ProcessedAsync(paid)); Assert.Equal(1, await ProcessedAsync(placed));
        }
    }

    [Fact]
    public async Task Other_orders_are_not_touched()
    {
        var p = new OrderSummaryProjector(infra.Db); var a = Guid.NewGuid(); var b = Guid.NewGuid();
        await ParkAsync(a, nameof(OrderPaid), Paid(a));
        await ParkAsync(b, nameof(OrderPlaced), Placed(b));
        var result = await new DeadLetterReplayer(infra.Db, p).ReplayAsync(a.ToString(), default);
        Assert.NotNull(result.StoppedAt);
        Assert.Null(await p.GetAsync(b, default)); Assert.Equal(1, await OpenAsync(b));
        await CloseAsync(a); await CloseAsync(b);
    }

    [Fact]
    public async Task Cancelled_after_order_placed_and_before_it_is_marked_can_be_repeated()
    {
        var p = new OrderSummaryProjector(infra.Db); var o = Guid.NewGuid();
        var paid = await ParkAsync(o, nameof(OrderPaid), Paid(o));
        var placed = await ParkAsync(o, nameof(OrderPlaced), Placed(o));
        await using var other = await infra.Db.OpenConnectionAsync();
        await using var tx = await other.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand($"select 1 from dead_letters where message_id = '{placed}' for update", other, tx)) await hold.ExecuteNonQueryAsync();
        using var cts = new CancellationTokenSource();
        var replay = new DeadLetterReplayer(infra.Db, p).ReplayAsync(o.ToString(), cts.Token);
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (await ProcessedAsync(placed) == 0) { Assert.True(DateTime.UtcNow < deadline); await Task.Delay(50); }
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => replay);
        await tx.RollbackAsync();
        Assert.Equal(2, await OpenAsync(o)); Assert.Equal(0, await ProcessedAsync(paid));
        Assert.Null((await new DeadLetterReplayer(infra.Db, p).ReplayAsync(o.ToString(), default)).StoppedAt);
        Assert.Equal("Paid", (await p.GetAsync(o, default))!.Status); Assert.Equal(0, await OpenAsync(o));
    }
}
