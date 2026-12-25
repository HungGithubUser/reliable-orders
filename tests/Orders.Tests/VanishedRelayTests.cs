using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// The machine of the active relay disappears in the middle of a batch (power loss, network cut): no FIN and no RST reach PostgreSQL.
/// Its session stays "idle in transaction" with the relay's advisory lock, and no other replica may publish until PostgreSQL notices.
/// </summary>
public sealed class VanishedRelayTests(ITestOutputHelper output) : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine")
        .WithCreateParameterModifier(p => p.HostConfig.CapAdd = ["NET_ADMIN"]) // for iptables
        .Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await ExecAsync("for i in 1 2 3 4 5; do apk add --no-cache iptables && exit 0; sleep 3; done; exit 1"); // a download
    }

    [Theory]
    [InlineData(false)] // while it waits for Kafka: only a keepalive can notice that
    [InlineData(true)]  // before it acknowledged PostgreSQL's last answer: Linux then sends no keepalives, only tcp_user_timeout ends it early
    public async Task Another_replica_takes_over_when_the_active_relays_machine_vanishes(bool lastAnswerLost)
    {
        await using var db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await new Schema(db).EnsureAsync();
        await using (var insert = db.CreateCommand("insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'X', '{}')"))
            await insert.ExecuteNonQueryAsync();

        await using var blocker = await db.OpenConnectionAsync();
        await using var tableLock = await blocker.BeginTransactionAsync();
        if (lastAnswerLost) // the relay gets the advisory lock, and then waits for the rows
            await using (var lockTable = new NpgsqlCommand("lock table outbox", blocker, tableLock)) await lockTable.ExecuteNonQueryAsync();

        var stop = new CancellationTokenSource();
        var active = new HangingPublisher();
        await using var vanishing = NpgsqlDataSource.Create(_postgres.GetConnectionString() + ";Application Name=vanishing");
        var batch = new OutboxRelay(vanishing, active, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(100, stop.Token);
        if (!lastAnswerLost) await active.Started.Task.WaitAsync(TimeSpan.FromSeconds(10)); // it holds the lock and is publishing

        int? port = null;
        for (var i = 0; port is null && i < 100; i++)
        {
            await using var find = db.CreateCommand($"select client_port from pg_stat_activity where application_name = 'vanishing' and {(lastAnswerLost ? "wait_event_type = 'Lock'" : "state = 'idle in transaction'")}");
            port = (int?)await find.ExecuteScalarAsync();
            if (port is null) await Task.Delay(100);
        }
        Assert.NotNull(port);
        await ExecAsync($"iptables -A INPUT -p tcp --sport {port} -j DROP && iptables -A OUTPUT -p tcp --dport {port} -j DROP");
        await tableLock.RollbackAsync(); // lastAnswerLost: PostgreSQL now sends the rows, and nobody answers

        var other = new OutboxRelay(db, new AcceptingPublisher(), NullLogger<OutboxRelay>.Instance);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        var published = 0;
        while (published == 0 && clock.Elapsed < TimeSpan.FromSeconds(90))
        {
            published = await other.PublishBatchAsync(100, default);
            if (published == 0) await Task.Delay(500);
        }
        output.WriteLine($"published {published} after {clock.Elapsed.TotalSeconds:F1} s");
        stop.Cancel();
        _ = batch.ContinueWith(t => t.Exception, TaskScheduler.Default);
        Assert.Equal(1, published);
    }

    private async Task ExecAsync(string command)
    {
        var result = await _postgres.ExecAsync(["sh", "-c", command]);
        Assert.True(result.ExitCode == 0, result.Stdout + result.Stderr);
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    private sealed class HangingPublisher : IMessagePublisher
    {
        public readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            Started.TrySetResult();
            return Task.Delay(Timeout.Infinite, ct);
        }
    }

    private sealed class AcceptingPublisher : IMessagePublisher
    {
        public Task PublishAsync(OutboxMessage message, CancellationToken ct) => Task.CompletedTask;
    }
}
