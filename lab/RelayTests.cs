using Microsoft.EntityFrameworkCore;

namespace Proofs;

// A polling outbox relay: it counts every failed send as a retry of that message, moves on to the next one,
// and stops calling the broker for a while after five failures in a row (circuit breaker).
[Collection("sql")]
public class RelayTests(SqlFixture sql)
{
    const int MaxRetries = 10;

    [Fact]
    public async Task Broker_outage_does_not_dead_letter_healthy_messages()
    {
        var cs = await SeedAsync("a", "b", "c", "d", "e", "f", "g", "h");
        var relay = new Relay(cs, send: _ => throw new IOException("broker down"));
        for (var i = 0; i < MaxRetries; i++) await relay.RunOnceAsync();

        await using var db = new ShopDb(cs);
        var parked = await db.Outbox.CountAsync(x => x.DeadLetteredAt != null);
        Assert.True(parked == 0, $"{parked} of 8 healthy messages were dead-lettered; the broker was called {relay.Calls} times");
    }

    [Fact]
    public async Task Older_balance_does_not_overwrite_a_newer_one_after_a_retry()
    {
        var cs = await SeedAsync("100", "250");
        var shown = "";
        var failFirst = true;
        var relay = new Relay(cs, send: payload =>
        {
            if (payload == "100" && failFirst) { failFirst = false; throw new TimeoutException(); }
            shown = payload; // the consumer writes whatever arrives last
        });
        await relay.RunOnceAsync();
        await relay.RunOnceAsync();
        Assert.Equal("250", shown);
    }

    [Fact]
    public async Task Control_only_the_bad_message_is_dead_lettered_when_the_broker_is_up()
    {
        var cs = await SeedAsync("a", "bad", "c");
        var relay = new Relay(cs, send: p => { if (p == "bad") throw new InvalidDataException(); });
        for (var i = 0; i < MaxRetries; i++) await relay.RunOnceAsync();

        await using var db = new ShopDb(cs);
        Assert.Equal("bad", (await db.Outbox.SingleAsync(x => x.DeadLetteredAt != null)).Payload);
        Assert.Equal(2, await db.Outbox.CountAsync(x => x.ProcessedAt != null));
    }

    async Task<string> SeedAsync(params string[] payloads)
    {
        var cs = await sql.NewDatabaseAsync();
        await using var db = new ShopDb(cs);
        foreach (var p in payloads) { db.Outbox.Add(new OutboxRow { Payload = p }); await db.SaveChangesAsync(); }
        return cs;
    }

    sealed class Relay(string cs, Action<string> send)
    {
        int _failures;
        bool _open; // stays open here: the test covers one break period
        public int Calls { get; private set; }

        public async Task RunOnceAsync()
        {
            await using var db = new ShopDb(cs);
            var rows = await db.Outbox
                .Where(x => x.ProcessedAt == null && x.DeadLetteredAt == null && x.RetryCount < MaxRetries)
                .OrderBy(x => x.Id).Take(50).ToListAsync();
            foreach (var row in rows)
            {
                try { Send(row.Payload); row.ProcessedAt = DateTime.UtcNow; }
                catch (Exception)
                {
                    if (++row.RetryCount >= MaxRetries) row.DeadLetteredAt = DateTime.UtcNow;
                }
            }
            await db.SaveChangesAsync();
        }

        void Send(string payload)
        {
            if (_open) throw new InvalidOperationException("Circuit is open.");
            Calls++;
            try { send(payload); _failures = 0; }
            catch { _open = ++_failures >= 5; throw; }
        }
    }
}
