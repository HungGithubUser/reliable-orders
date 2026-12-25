using System.Diagnostics;
using System.Text.Json;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using OldService;
using Shop;

public sealed partial class RecountTests
{
    const string CountQuery = """
        select count("OutboxId") as with_outbox_id,
               count("InboxMessageId") as with_inbox_message_id,
               min("SentTime") as oldest
        from "OutboxMessage";
        """;
    const string ReadQuery = """select "MessageId", "MessageType", "Body" from "OutboxMessage" where "InboxMessageId" is not null;""";

    /// <summary>The queries of the article with rows of both kinds, then a row whose message is in no queue any more.</summary>
    [Fact]
    public async Task Part2_queries_and_rows_whose_message_is_gone()
    {
        await KillUntilInboxRowsAsync();
        var bus = new List<Guid>();
        for (var i = 0; i < 3; i++)           // the delivery service is off in this process, so nobody sends these rows
        {
            using var scope = _otherTeam.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();
            bus.Add(Guid.NewGuid());
            db.Add(new Order { Id = bus[i] });
            await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(bus[i], "bus"));
            await db.SaveChangesAsync();
        }
        Say("rows: " + await RowsAsync());
        Say("count query:\n" + await PsqlAsync(CountQuery));
        Say("total " + await SqlAsync("""select count(*) from "OutboxMessage" """) + ", rows with both ids or none: " +
            await SqlAsync("""select count(*) from "OutboxMessage" where ("OutboxId" is null) = ("InboxMessageId" is null)"""));
        var read = await PsqlAsync(ReadQuery, "-tA", "-F", "\t", "-R", "\u001e");     // Body has line breaks
        Say("select, as psql shows it:\n" + string.Join('\n', (await PsqlAsync(ReadQuery)).Split('\n').Take(34)));
        var rows = Rows(read);
        var stuck = rows.Select(r => r.Order).ToList();
        Say($"select: {rows.Count} rows, order ids that v8 handled: {await SqlAsync($"select count(distinct order_id) from handled where order_id in ({string.Join(",", stuck.Select(x => $"'{x}'"))})")}");
        _published.AddRange(bus);

        await CtlAsync("purge_queue", "orders");
        Say($"purged: orders {await QueueAsync("orders")}, orders_error {await QueueAsync("orders_error")}, delayed {await DelayedAsync()}");
        var v8 = await V8Async(consume: true, send: true);
        var watch = Stopwatch.StartNew();
        await PublishAsync(50);
        while (watch.Elapsed.TotalSeconds < 90)
        {
            await Task.Delay(15000);
            Say($"v8 fully running for {watch.Elapsed.TotalSeconds:0} s: {await RowsAsync()}");
        }
        Assert.Equal($"{rows.Count}", await SqlAsync("""select count(*) from "OutboxMessage" where "InboxMessageId" is not null"""));
        Say("count query:\n" + await PsqlAsync(CountQuery));
        Say("bus rows handled: " + await SqlAsync("select count(*) from handled where kind = 'bus'"));
        await ReportStuckAsync("before the repair", stuck);

        // The repair in the article: publish what the receiver does not have, with the old MessageId, then delete the row.
        var published = 0;
        foreach (var (id, order) in rows)
        {
            if (!_confirmed.ContainsKey(order))
            {
                await _otherTeam.Services.GetRequiredService<IBus>().Publish(new OrderConfirmed(order), c => c.MessageId = id);
                published++;
            }
            await SqlAsync($"""delete from "OutboxMessage" where "MessageId" = '{id}'""");
        }
        await ReportStuckAsync($"after the repair, {published} published by hand", stuck);
        Say("same MessageId as the row: " + rows.Count(r => _confirmed[r.Order].All(m => Guid.Parse(m) == r.Id)));
        Say("count query:\n" + await PsqlAsync(CountQuery));
        await v8.TermAsync();
    }

    /// <summary>60 handlers that end 4.0 to 6.4 s after they start; v8 gets SIGTERM right after the start.</summary>
    [Theory]
    [InlineData(5, 0)]        // the host gives up after 5 s
    [InlineData(30, 5)]       // the host would wait 30 s, but gets SIGKILL after 5 s, as Kubernetes does after the grace period
    [InlineData(30, 0)]       // longer than the slowest handler
    public async Task Part2_slow_handler(int shutdownSeconds, int killAfterSeconds)
    {
        for (var round = 1; round <= 5; round++)
        {
            var v8 = await StartAsync("v8", _pg.GetConnectionString(), _mq.GetConnectionString(), "True", "True", "False", $"{shutdownSeconds}");
            for (var i = 0; i < 60; i++) await PublishAsync(1, $"slow:{4000 + i * 40}");
            await UntilAsync("all handlers busy", async () =>
                (await CtlAsync("list_queues", "--silent", "name", "messages_unacknowledged")).Split('\n').Any(l => l.Trim() == "orders\t60"));
            var before = int.Parse(await SqlAsync("select count(*) from handled"));
            var watch = Stopwatch.StartNew();
            var stop = v8.TermAsync();
            if (killAfterSeconds > 0 && await Task.WhenAny(stop, Task.Delay(killAfterSeconds * 1000)) != stop) await v8.KillAsync();
            var (code, _) = await stop;
            var seconds = watch.Elapsed.TotalSeconds;
            await Task.Delay(1500);
            Say($"round {round}: exit {code} after {seconds:0.0} s, {await RowsAsync()}, handled {int.Parse(await SqlAsync("select count(*) from handled")) - before} of 60, back in the queue {await QueueAsync("orders")}");
            if (round == 1) foreach (var l in v8.Lines.Take(6)) Say("  log: " + l);

            // v8 once more, with time to finish: the step in the article
            var again = await StartAsync("v8", _pg.GetConnectionString(), _mq.GetConnectionString(), "True", "True", "False", "30");
            await QuietAsync();
            await again.TermAsync();
            Say($"  v8 again: {await RowsAsync()}");
        }
        await ReportAsync($"shutdown timeout {shutdownSeconds}, SIGKILL after {killAfterSeconds}");
    }

    static List<(Guid Id, Guid Order)> Rows(string tabbed) => tabbed.Split('\u001e', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        .Where(l => l.Split('\t').Length == 3 && l.Contains("OrderConfirmed"))
        .Select(l => l.Split('\t'))
        .Select(f => (Guid.Parse(f[0]), JsonDocument.Parse(f[2]).RootElement.GetProperty("message").GetProperty("orderId").GetGuid())).ToList();

    async Task ReportStuckAsync(string when, List<Guid> stuck)
    {
        await DrainAsync();
        Say($"[{when}] {await RowsAsync()}; event of the {stuck.Count} rows: " + string.Join(", ",
            stuck.GroupBy(id => _confirmed.TryGetValue(id, out var m) ? m.Count : 0).OrderBy(g => g.Key).Select(g => $"{g.Key}x sent: {g.Count()}")));
    }

    async Task<string> PsqlAsync(string sql, params string[] options)
    {
        var r = await _pg.ExecAsync(["psql", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", .. options, "-c", sql]);
        Assert.True(r.ExitCode == 0, r.Stderr);
        return r.Stdout.TrimEnd();
    }
}
