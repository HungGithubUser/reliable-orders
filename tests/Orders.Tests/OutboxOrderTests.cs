using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// One AppendAsync call may carry several events. Their outbox rows are written in one transaction, so they share
/// created_at (now() is the transaction's start time). The relay must still publish them in the order they were appended.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class OutboxOrderTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task Events_appended_in_one_transaction_are_relayed_in_the_order_they_were_appended()
    {
        const int appends = 200, eventsPerAppend = 5;
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        var store = new EventStore(infra.Db);
        var streams = new List<Guid>();
        for (var i = 0; i < appends; i++)
        {
            var id = Guid.NewGuid();
            streams.Add(id);
            var events = new List<OrderEvent> { new OrderPlaced(id, "c-1", 10m, DateTimeOffset.UtcNow) };
            for (var n = 1; n < eventsPerAppend; n++) events.Add(new OrderPaid(id, $"pay-{n}", DateTimeOffset.UtcNow));
            await store.AppendAsync(id, 0, events, default);
        }

        var published = new List<OutboxMessage>();
        var relay = new OutboxRelay(infra.Db, new RecordingPublisher(published), NullLogger<OutboxRelay>.Instance);
        while (await relay.PublishBatchAsync(100, default) > 0) { }

        var expected = Enumerable.Range(0, eventsPerAppend).ToArray();
        var outOfOrder = 0;
        foreach (var id in streams)
        {
            var relayed = published.Where(m => m.StreamId == id).Select(Position).ToArray();
            Assert.Equal(eventsPerAppend, relayed.Length);
            if (!relayed.SequenceEqual(expected)) outOfOrder++;
        }

        output.WriteLine($"C1: {outOfOrder} of {appends} appends of {eventsPerAppend} events were relayed out of order");
        Assert.True(outOfOrder == 0, $"{outOfOrder} of {appends} appends of {eventsPerAppend} events were relayed out of order");
    }

    [Fact]
    public async Task An_outbox_table_from_before_seq_is_numbered_in_the_old_relay_order()
    {
        // Schema.Sql names its tables without a schema, so a search path gives this test an outbox table of its own.
        var schema = $"old_{Guid.NewGuid():N}";
        await infra.ExecuteAsync($"create schema {schema}");
        await using var db = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(infra.PostgresConnectionString) { SearchPath = schema }.ConnectionString);
        await using (var old = db.CreateCommand("""
            create table outbox (
                id           uuid primary key,
                stream_id    uuid        not null,
                type         text        not null,
                payload      jsonb       not null,
                created_at   timestamptz not null default now(),
                published_at timestamptz null
            );
            create index outbox_unpublished on outbox (created_at, id) where published_at is null;
            -- stored newest first, so the order of the rows in the table is the opposite of the old relay order
            insert into outbox (id, stream_id, type, payload, created_at)
            select gen_random_uuid(), gen_random_uuid(), 'Old', '{}'::jsonb, now() - make_interval(secs => n)
            from generate_series(1, 50) n;
            """))
        {
            await old.ExecuteNonQueryAsync();
        }

        await new Schema(db).EnsureAsync();
        await new Schema(db).EnsureAsync(); // safe to run again
        await using (var insert = db.CreateCommand("insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'New', '{}'::jsonb)"))
        {
            await insert.ExecuteNonQueryAsync();
        }

        Assert.Equal(await IdsAsync(db, "created_at, id"), await IdsAsync(db, "seq"));
        await infra.ExecuteAsync($"drop schema {schema} cascade");
    }

    private static async Task<List<Guid>> IdsAsync(NpgsqlDataSource db, string orderBy)
    {
        var ids = new List<Guid>();
        await using var cmd = db.CreateCommand($"select id from outbox order by {orderBy}");
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync()) ids.Add(reader.GetGuid(0));
        return ids;
    }

    // 0 for OrderPlaced, n for the OrderPaid with payment id "pay-n".
    private static int Position(OutboxMessage m) =>
        m.Type == nameof(OrderPlaced) ? 0 : int.Parse(Regex.Match(m.Payload, "\"pay-(\\d+)\"").Groups[1].Value);

    private sealed class RecordingPublisher(List<OutboxMessage> published) : IMessagePublisher
    {
        public Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            published.Add(message);
            return Task.CompletedTask;
        }
    }
}
