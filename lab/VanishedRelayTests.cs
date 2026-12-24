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
        await ExecAsync("apk add --no-cache iptables");
    }

    [Fact]
    public async Task Another_replica_takes_over_when_the_active_relays_machine_vanishes()
    {
        await using var db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await new Schema(db).EnsureAsync();
        await using (var insert = db.CreateCommand("insert into outbox (id, stream_id, type, payload) values (gen_random_uuid(), gen_random_uuid(), 'X', '{}')"))
            await insert.ExecuteNonQueryAsync();

        var stop = new CancellationTokenSource();
        var active = new HangingPublisher();
        await using var vanishing = NpgsqlDataSource.Create(_postgres.GetConnectionString() + ";Application Name=vanishing");
        var batch = new OutboxRelay(vanishing, active, NullLogger<OutboxRelay>.Instance).PublishBatchAsync(100, stop.Token);
        await active.Started.Task.WaitAsync(TimeSpan.FromSeconds(10)); // it holds the lock and is publishing

        int port;
        await using (var find = db.CreateCommand("select client_port from pg_stat_activity where application_name = 'vanishing' and state = 'idle in transaction'"))
            port = (int)(await find.ExecuteScalarAsync())!;
        await ExecAsync($"iptables -A INPUT -p tcp --sport {port} -j DROP && iptables -A OUTPUT -p tcp --dport {port} -j DROP");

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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Unacked(bool userTimeout)
    {
        await using var db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using var gone = await NpgsqlDataSource.Create(_postgres.GetConnectionString()).OpenConnectionAsync();
        await using var tx = await gone.BeginTransactionAsync();
        await using (var l = new NpgsqlCommand("select pg_advisory_xact_lock(77), set_config('tcp_keepalives_idle', '10', true), set_config('tcp_keepalives_interval', '5', true), set_config('tcp_keepalives_count', '4', true)" + (userTimeout ? ", set_config('tcp_user_timeout', '30000', true)" : ""), gone, tx)) await l.ExecuteNonQueryAsync();
        int port; await using (var f = new NpgsqlCommand("select client_port from pg_stat_activity where pid = pg_backend_pid()", gone, tx)) port = (int)(await f.ExecuteScalarAsync())!;
        var sleep = new NpgsqlCommand("select pg_sleep(4)", gone, tx).ExecuteNonQueryAsync();
        await Task.Delay(500);
        await ExecAsync($"iptables -A INPUT -p tcp --sport {port} -j DROP && iptables -A OUTPUT -p tcp --dport {port} -j DROP");
        await Task.Delay(6000);
        var sock = await _postgres.ExecAsync(["sh", "-c", $"cat /proc/net/tcp /proc/net/tcp6 | grep -i ':{port:X4} 01 '"]);
        output.WriteLine("SOCK " + sock.Stdout.Trim());
        var clock = System.Diagnostics.Stopwatch.StartNew(); var got = false;
        while (!got && clock.Elapsed < TimeSpan.FromSeconds(120)) { await using var c = db.CreateCommand("select pg_try_advisory_lock(77)"); got = (bool)(await c.ExecuteScalarAsync())!; if (!got) await Task.Delay(500); }
        output.WriteLine($"UNACKED userTimeout={userTimeout} got={got} after {clock.Elapsed.TotalSeconds:F1} s");
        _ = sleep.ContinueWith(t => t.Exception, TaskScheduler.Default);
        Assert.True(got);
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
