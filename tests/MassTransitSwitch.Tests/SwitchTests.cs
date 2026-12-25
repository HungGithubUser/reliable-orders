using MassTransit;
using Microsoft.Extensions.Hosting;
using NewService;
using Shop;
using Xunit.Abstractions;

namespace MassTransitSwitch.Tests;

/// <summary>
/// A service moves from MassTransit 8.5.13 to Wolverine 7.4.3, on the same RabbitMQ queue and PostgreSQL database.
/// What happens to the work that v8 left behind (see <see cref="SwitchTestBase"/>)?
///
/// Not tested: MassTransit v9, sagas, messages scheduled with Quartz.NET or Hangfire, request/response, both libraries consuming at the same time,
/// quorum queues, other brokers and databases.
/// </summary>
public sealed class SwitchTests(ITestOutputHelper output) : SwitchTestBase(output)
{
    [Fact]
    public async Task Control_v8_starts_again_and_handles_everything_once_except_the_error_queue()
    {
        var old = OldService(consume: true, sendOutbox: true);
        await old.StartAsync();
        await UntilAsync("all but _error handled", async () => await TimesHandledAsync([.. Queued, .. Outbox, Delayed]) == 7);
        await SettleAsync();
        await old.StopAsync();

        Assert.Equal("delayed by v8 x1, done by v8 x1, outbox by v8 x3, queued by v8 x3", await HandledAsync());
        Assert.Equal((0, 0, 0, 1), await LeftAsync());
    }

    [Fact]
    public async Task Wolverine_with_interop_handles_the_queue_but_not_the_outbox_rows_or_the_error_queue()
    {
        using var wolverine = NewService(Setup.Interop);
        await wolverine.StartAsync();
        await UntilAsync("queue and delayed handled", async () => await TimesHandledAsync([.. Queued, Delayed]) == 4);
        await SettleAsync();

        // "done" was handled by v8 before: Wolverine does not read the v8 inbox, so the copy is handled again.
        Assert.Equal("delayed by wolverine x1, done by v8 x1, done by wolverine x1, queued by wolverine x3", await HandledAsync());
        Assert.Equal((3, 0, 0, 1), await LeftAsync());
        Say("unsent: " + await PsqlAsync("""select "MessageType", count(*), min("SentTime") from "OutboxMessage" group by "MessageType";"""));

        // The repair: v8 once more, only to send its own rows.
        var sender = OldService(consume: false, sendOutbox: true);
        await sender.StartAsync();
        await UntilAsync("outbox rows sent and handled", async () => await OutboxRowsAsync() == 0 && await TimesHandledAsync(Outbox) == 3);
        await sender.StopAsync();
        await MoveErrorsBackAsync();
        await UntilAsync("the message from _error handled", async () => await TimesHandledAsync(Error) == 1);
        await SettleAsync();

        Assert.Equal("delayed by wolverine x1, done by v8 x1, done by wolverine x1, error by wolverine x1, outbox by wolverine x3, queued by wolverine x3", await HandledAsync());
        Assert.Equal((0, 0, 0, 0), await LeftAsync());
        await wolverine.StopAsync();
    }

    [Fact]
    public async Task A_message_that_v8_scheduled_through_the_delayed_exchange_is_handled_once_by_Wolverine()
    {
        var scheduled = Guid.NewGuid();
        await PublishFromV8Async(bus => bus.CreateDelayedMessageScheduler().SchedulePublish(TimeSpan.FromSeconds(20), new OrderPlaced(scheduled, "scheduled")));
        await UntilAsync("two wait in the delayed exchanges", async () => await DelayedAsync() == 2);

        using var wolverine = NewService(Setup.Interop);
        await wolverine.StartAsync();
        Assert.Equal(0, await TimesHandledAsync(scheduled));     // it still waits when Wolverine starts
        await UntilAsync("scheduled handled", async () => await TimesHandledAsync(scheduled) == 1);
        await UntilAsync("the rest handled", async () => await TimesHandledAsync([.. Queued, Delayed]) == 4);
        await SettleAsync();
        await wolverine.StopAsync();

        Assert.Equal("delayed by wolverine x1, done by v8 x1, done by wolverine x1, queued by wolverine x3, scheduled by wolverine x1", await HandledAsync());
    }

    [Fact]
    public async Task Back_to_v8_after_Wolverine_has_worked()
    {
        Guid copy = Guid.NewGuid(), copyMessageId = Guid.NewGuid(), poison = Guid.NewGuid(), fresh = Guid.NewGuid();
        using var wolverine = NewService(Setup.Interop);
        await wolverine.StartAsync();
        await PublishFromV8Async(async bus =>
        {
            await bus.Publish(new OrderPlaced(copy, "copy"), context => context.MessageId = copyMessageId);
            await bus.Publish(new OrderPlaced(poison, "poison"));
        });
        await UntilAsync("queue, delayed and copy handled", async () => await TimesHandledAsync([.. Queued, Delayed, copy]) == 5);
        await UntilAsync("one dead letter", async () => await PsqlAsync("select count(*) from wolverine.wolverine_dead_letters;") == "1");

        // Nothing that Wolverine took from the queue may still be waiting in its own tables.
        await UntilAsync("Wolverine has nothing left", async () => await PsqlAsync("select count(*) from wolverine.wolverine_incoming_envelopes where status <> 'Handled';") == "0");
        Say("inbox: " + await PsqlAsync("select status, count(*) from wolverine.wolverine_incoming_envelopes group by status;"));
        await wolverine.StopAsync();

        // Published while neither service runs, together with a second copy of a message that Wolverine handled.
        await PublishFromV8Async(async bus =>
        {
            await bus.Publish(new OrderPlaced(fresh, "fresh"));
            await bus.Publish(new OrderPlaced(copy, "copy"), context => context.MessageId = copyMessageId);
        });

        var old = OldService(consume: true, sendOutbox: true);
        await old.StartAsync();
        await UntilAsync("fresh and outbox handled", async () => await TimesHandledAsync([fresh, .. Outbox]) == 4);
        await SettleAsync();
        await old.StopAsync();

        // The v8 inbox does not know what Wolverine handled, so the copy is handled again. The dead letter stays with Wolverine.
        Assert.Equal("copy by v8 x1, copy by wolverine x1, delayed by wolverine x1, done by v8 x1, done by wolverine x1, fresh by v8 x1, outbox by v8 x3, queued by wolverine x3", await HandledAsync());
        Assert.Equal((0, 0, 0, 1), await LeftAsync());
        Assert.Equal("1", await PsqlAsync("select count(*) from wolverine.wolverine_dead_letters;"));
    }

    [Fact]
    public async Task Wolverine_without_interop_empties_the_queue_with_empty_messages()
    {
        using var wolverine = NewService(Setup.WithoutInterop);
        await wolverine.StartAsync();
        await UntilAsync("handler called 5 times", async () => await TimesHandledAsync(Guid.Empty) == 5);
        await SettleAsync();
        await wolverine.StopAsync();

        Assert.Equal("(null) by wolverine x5, done by v8 x1", await HandledAsync());
        Assert.DoesNotContain(Logs.Lines, line => line.StartsWith("Error") || line.StartsWith("Critical"));     // nothing reports the loss
        Assert.Equal((3, 0, 0, 1), await LeftAsync());
    }

    [Fact]
    public async Task Wolverine_with_its_default_dead_letter_queue_does_not_start_and_loses_nothing()
    {
        using var wolverine = NewService(Setup.DefaultDeadLetterQueue);
        var refused = await Assert.ThrowsAnyAsync<Exception>(() => wolverine.StartAsync());
        Say(refused.Message);
        Assert.Contains("already exists with a different configuration", refused.Message);
        Assert.Contains(Logs.Lines, line => line.Contains("PRECONDITION_FAILED"));

        await UntilAsync("the delayed message is back in the queue", async () => await QueueAsync("orders") == 5);
        Assert.Equal("done by v8 x1", await HandledAsync());
        Assert.Equal((3, 0, 5, 1), await LeftAsync());
    }

    [Theory]
    [InlineData(Setup.Interop, 1, 0)]                             // kept in Wolverine's table
    [InlineData(Setup.WithoutStorage, 0, 1)]                      // kept in the dead-letter queue
    [InlineData(Setup.WithoutStorageAndDeadLetterQueue, 0, 0)]    // DisableDeadLetterQueueing() without storage: lost
    public async Task Where_a_message_that_fails_in_Wolverine_ends(Setup setup, int inTable, int inQueue)
    {
        using var wolverine = NewService(setup);
        await wolverine.StartAsync();
        await PublishFromV8Async(bus => bus.Publish(new OrderPlaced(Guid.NewGuid(), "poison")));
        await UntilAsync("the message was given up", () => Task.FromResult(Logs.Lines.Any(line => line.Contains("was moved to the error queue"))));
        await UntilAsync("queue and delayed handled", async () => await TimesHandledAsync([.. Queued, Delayed]) == 4);
        await SettleAsync();
        await wolverine.StopAsync();       // a message that Wolverine still held would go back to the queue here

        var table = await PsqlAsync("select to_regclass('wolverine.wolverine_dead_letters') is not null;") == "t"
            ? int.Parse(await PsqlAsync("select count(*) from wolverine.wolverine_dead_letters;")) : 0;
        Assert.Equal((inTable, inQueue), (table, await QueueAsync(WolverineHost.DeadLetters)));
        Assert.Equal(inQueue + 1, await AllQueuesAsync());     // and in no other queue, such as Wolverine's default dead-letter queue
        Assert.Equal((3, 0, 0, 1), await LeftAsync());     // the 1 in _error is the message that v8 left there
    }

    [Fact]
    public async Task Safe_order_empty_four_places_first_and_every_message_is_handled_once()
    {
        // 1. Nobody publishes. v8 keeps running, with its outbox delivery.
        var old = OldService(consume: true, sendOutbox: true);
        await old.StartAsync();
        await UntilAsync("queue and outbox empty", async () => await OutboxRowsAsync() == 0 && await QueueAsync("orders") == 0);
        Assert.Equal(1, await DelayedAsync());          // the queue is empty, and still a message is on its way
        Say("queue empty, but: " + await CurlAsync("exchanges/%2F?columns=name,type,messages_delayed"));

        // 2. The cause is fixed: move _error back while v8 runs.
        await MoveErrorsBackAsync();

        // 3. All four places empty, three times in a row.
        var timesEmpty = 0;
        await UntilAsync("all four empty, three times", async () =>
        {
            timesEmpty = await LeftAsync() == (0, 0, 0, 0) ? timesEmpty + 1 : 0;
            await Task.Delay(1000);
            return timesEmpty == 3;
        });
        Say("queues:\n" + await RabbitMqCtlAsync("list_queues", "--silent", "name", "type", "arguments", "messages_ready", "messages_unacknowledged"));
        await old.StopAsync();

        // 4. Wolverine takes the queue. A service that is still on v8 can go on publishing to it.
        using var wolverine = NewService(Setup.Interop);
        await wolverine.StartAsync();
        Guid fresh = Guid.NewGuid(), poison = Guid.NewGuid(), later = Guid.NewGuid();
        await PublishFromV8Async(async bus =>
        {
            await bus.Publish(new OrderPlaced(fresh, "fresh"));
            await bus.Publish(new OrderPlaced(poison, "poison"));
        });
        await UntilAsync("fresh handled", async () => await TimesHandledAsync(fresh) == 1);

        // A message that fails now is in Wolverine's table, not in _error.
        const string deadLetters = "select message_type, exception_type, exception_message from wolverine.wolverine_dead_letters;";
        await UntilAsync("one dead letter", async () => await PsqlAsync("select count(*) from wolverine.wolverine_dead_letters;") == "1");
        Say("dead letter: " + await PsqlAsync(deadLetters));
        Assert.Equal((0, 0, 0, 0), await LeftAsync());

        // 5. Clean up. Wolverine does not need the v8 tables.
        await PsqlAsync("""drop table "OutboxMessage", "OutboxState", "InboxState";""");
        await PublishFromV8Async(bus => bus.Publish(new OrderPlaced(later, "later")));
        await UntilAsync("later handled", async () => await TimesHandledAsync(later) == 1);
        await SettleAsync();
        await wolverine.StopAsync();

        Assert.Equal("delayed by v8 x1, done by v8 x1, error by v8 x1, fresh by wolverine x1, later by wolverine x1, outbox by v8 x3, queued by v8 x3", await HandledAsync());
    }
}
