using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.PostgreSql;

namespace Orders.Tests;

/// <summary>
/// While the relay waits for Kafka, its transaction is open and idle. A server with a short idle_in_transaction_session_timeout
/// ends that session before the rows are marked, and without a limit of its own the relay sends the same batch again, every time.
/// </summary>
public sealed class IdleTransactionLimitTests : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine")
        .WithCommand("-c", "idle_in_transaction_session_timeout=2s")
        .Build();

    public Task InitializeAsync() => _postgres.StartAsync();

    [Fact]
    public async Task A_batch_slower_than_the_servers_limit_is_sent_once_and_marked()
    {
        await using var db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await new Schema(db).EnsureAsync();
        await using (var insert = db.CreateCommand("insert into outbox (id, stream_id, type, payload) select gen_random_uuid(), gen_random_uuid(), 'X', '{}' from generate_series(1, 10)"))
            await insert.ExecuteNonQueryAsync();

        var publisher = new SlowPublisher(); // 10 messages of 0.5 s: 5 s in one transaction, more than the 2 s of the server
        // One pooled connection that Npgsql does not reset, so that the last check sees what the relay left behind on it.
        await using var relayDb = NpgsqlDataSource.Create(_postgres.GetConnectionString() + ";Maximum Pool Size=1;No Reset On Close=true");
        using var relay = new OutboxRelay(relayDb, publisher, NullLogger<OutboxRelay>.Instance);
        await relay.StartAsync(default);
        await using var count = db.CreateCommand("select count(*) from outbox where published_at is not null");
        var clock = Stopwatch.StartNew();
        while ((long)(await count.ExecuteScalarAsync())! < 10 && publisher.Sent.Count <= 10 && clock.Elapsed < TimeSpan.FromSeconds(60))
            await Task.Delay(200); // until the batch is marked, or a second attempt starts because the first one was undone
        await relay.StopAsync(default);

        // marked, sent, different messages sent
        Assert.Equal((10L, 10, 10), ((long)(await count.ExecuteScalarAsync())!, publisher.Sent.Count, publisher.Sent.Distinct().Count()));

        // The relay's own limit is for its transaction only: afterwards its connection has the server's limit again.
        await using var show = relayDb.CreateCommand("show idle_in_transaction_session_timeout");
        Assert.Equal("2s", await show.ExecuteScalarAsync());
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    private sealed class SlowPublisher : IMessagePublisher
    {
        public readonly ConcurrentQueue<Guid> Sent = new();

        public async Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            await Task.Delay(500, ct);
            Sent.Enqueue(message.Id);
        }
    }
}
