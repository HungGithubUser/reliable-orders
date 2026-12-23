using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// How long a committed outbox row waits before the relay publishes it: polling versus LISTEN/NOTIFY.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class RelayLatencyTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task A_listening_relay_publishes_a_new_row_long_before_its_next_poll()
    {
        // Idle wait 10 s: without the notification, the row would wait up to 10 s.
        var latencies = await MeasureAsync(new OutboxRelayOptions { ListenForNotifications = true, IdleWait = TimeSpan.FromSeconds(10) }, rows: 10);
        output.WriteLine($"LISTEN/NOTIFY, 10 s fallback poll: {Describe(latencies)}");
        Assert.All(latencies, l => Assert.True(l < TimeSpan.FromSeconds(1), $"published after {l.TotalMilliseconds:F0} ms"));
    }

    [Fact]
    public async Task A_rolled_back_insert_wakes_nobody_and_publishes_nothing()
    {
        var published = new ConcurrentDictionary<Guid, long>();
        using var cts = new CancellationTokenSource();
        var relay = new OutboxRelay(infra.Db, new TimingPublisher(published), NullLogger<OutboxRelay>.Instance,
            new OutboxRelayOptions { IdleWait = TimeSpan.FromSeconds(10) });
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        await relay.StartAsync(cts.Token);
        await using var listener = await infra.Db.OpenConnectionAsync(); // hears what the relay hears
        await using (var listen = new NpgsqlCommand("listen outbox", listener)) await listen.ExecuteNonQueryAsync();

        var id = Guid.NewGuid();
        await using (var conn = await infra.Db.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await InsertAsync(conn, tx, id);
            await tx.RollbackAsync();      // NOTIFY is transactional: a rolled-back insert sends nothing
        }
        var heardRollback = await listener.WaitAsync(TimeSpan.FromMilliseconds(500));
        await PublishOneAsync(published);  // the same insert, committed
        var heardCommit = await listener.WaitAsync(TimeSpan.FromSeconds(5));
        await relay.StopAsync(default);

        Assert.False(heardRollback);
        Assert.True(heardCommit);
        Assert.False(published.ContainsKey(id));
    }

    /// <summary>
    /// A firewall or NAT that drops an idle connection tells neither side: the socket stays open and nothing arrives on it.
    /// The relay must notice that and listen on a new connection, not wait for the fallback poll from then on.
    /// </summary>
    [Fact]
    public async Task A_listening_connection_that_is_cut_silently_is_replaced_before_the_next_poll()
    {
        var published = new ConcurrentDictionary<Guid, long>();
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        using var proxy = new ListenerCuttingProxy(infra.PostgresConnectionString);
        await using var db = NpgsqlDataSource.Create(proxy.ConnectionString);
        // Idle wait 30 s: without a new listening connection, a row would wait up to 30 s.
        var relay = new OutboxRelay(db, new TimingPublisher(published), NullLogger<OutboxRelay>.Instance,
            new OutboxRelayOptions { IdleWait = TimeSpan.FromSeconds(30) });
        await relay.StartAsync(default);
        try
        {
            await WaitForListenerAsync(proxy);
            await Task.Delay(500); // let it reach its idle wait
            var before = await PublishOneAsync(published);
            Assert.Equal(1, proxy.CutListeners());

            // This row normally waits until the keepalive fails. If the relay was still busy with the row before it, it picks
            // this one up at once, and the keepalive fails while the relay waits for the next.
            var afterCut = await PublishOneAsync(published);
            Assert.True(afterCut < TimeSpan.FromSeconds(10), $"the cut was not noticed: published after {afterCut.TotalSeconds:F1} s");
            await WaitForListenerAsync(proxy);
            await Task.Delay(500);
            var recovered = await PublishOneAsync(published);
            output.WriteLine($"published after: {before.TotalMilliseconds:F0} ms before the cut, {afterCut.TotalMilliseconds:F0} ms right after it, {recovered.TotalMilliseconds:F0} ms on the new connection");

            Assert.True(before < TimeSpan.FromSeconds(1), "the notification arrived through the proxy");
            Assert.True(recovered < TimeSpan.FromSeconds(1), "the relay is listening again");
        }
        finally
        {
            await relay.StopAsync(default);
        }
    }

    /// <summary>A row that commits while the relay is reconnecting, before its new LISTEN takes effect, sends no notification to it.</summary>
    [Fact]
    public async Task A_row_that_commits_while_the_relay_reconnects_does_not_wait_for_the_next_poll()
    {
        var published = new ConcurrentDictionary<Guid, long>();
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        using var proxy = new ListenerCuttingProxy(infra.PostgresConnectionString);
        await using var db = NpgsqlDataSource.Create(proxy.ConnectionString);
        var relay = new OutboxRelay(db, new TimingPublisher(published), NullLogger<OutboxRelay>.Instance,
            new OutboxRelayOptions { IdleWait = TimeSpan.FromSeconds(30) });
        await relay.StartAsync(default);
        try
        {
            await WaitForListenerAsync(proxy);
            await Task.Delay(500); // let it reach its idle wait
            proxy.ListenDelay = TimeSpan.FromSeconds(1); // the next LISTEN takes a second to reach the server
            Assert.Equal(1, proxy.CutListeners());
            await WaitForListenerAsync(proxy);
            var waited = await PublishOneAsync(published); // commits within that second
            output.WriteLine($"published {waited.TotalMilliseconds:F0} ms after a commit during the reconnect");
            Assert.True(waited < TimeSpan.FromSeconds(5), $"published after {waited.TotalSeconds:F1} s");
        }
        finally
        {
            await relay.StopAsync(default);
        }
    }

    private static async Task WaitForListenerAsync(ListenerCuttingProxy proxy)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15); // half the idle wait
        while (proxy.Listeners == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "the relay did not reconnect");
            await Task.Delay(5);
        }
    }

    private async Task<TimeSpan> PublishOneAsync(ConcurrentDictionary<Guid, long> published)
    {
        var id = Guid.NewGuid();
        await using (var conn = await infra.Db.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await InsertAsync(conn, tx, id);
            await tx.CommitAsync();
        }
        var committed = Stopwatch.GetTimestamp();
        while (!published.ContainsKey(id))
        {
            if (Stopwatch.GetElapsedTime(committed) > TimeSpan.FromSeconds(40)) throw new TimeoutException("row was not published");
            await Task.Delay(1);
        }
        return Stopwatch.GetElapsedTime(committed, published[id]);
    }

    /// <summary>
    /// Opt-in: ORDERS_BENCH=1. Latency with the default 200 ms polling versus LISTEN/NOTIFY, and what the NOTIFY
    /// trigger costs writers (PostgreSQL serializes the commits of transactions that sent a notification).
    /// </summary>
    [BenchmarkFact]
    public async Task Benchmark_polling_vs_notify_latency_and_the_cost_of_notify_for_writers()
    {
        for (var run = 1; run <= 3; run++)
        {
            var polling = await MeasureAsync(new OutboxRelayOptions { ListenForNotifications = false, IdleWait = TimeSpan.FromMilliseconds(200) }, rows: 50);
            var listening = await MeasureAsync(new OutboxRelayOptions { ListenForNotifications = true }, rows: 50);
            output.WriteLine($"run {run}: polling every 200 ms: {Describe(polling)}");
            output.WriteLine($"run {run}: LISTEN/NOTIFY:         {Describe(listening)}");
        }

        await InsertThroughputAsync(withNotify: false, 32, 250); // warm-up: connections, plans
        await InsertThroughputAsync(withNotify: true, 32, 250);
        foreach (var writers in new[] { 1, 8, 32 })
            for (var run = 1; run <= 3; run++)
            {
                var notifyFirst = run % 2 == 0; // alternate the order, so neither side always runs on a colder database
                var a = await InsertThroughputAsync(withNotify: notifyFirst, writers, perWriter: 8_000 / writers);
                var b = await InsertThroughputAsync(withNotify: !notifyFirst, writers, perWriter: 8_000 / writers);
                var (plain, notifying) = notifyFirst ? (b, a) : (a, b);
                output.WriteLine($"run {run}: {writers,2} writers, 8,000 single-row transactions: without trigger {plain:F0}/s, with NOTIFY trigger {notifying:F0}/s");
            }
    }

    // --- helpers -------------------------------------------------------------------------------

    private async Task<List<TimeSpan>> MeasureAsync(OutboxRelayOptions options, int rows)
    {
        var published = new ConcurrentDictionary<Guid, long>();
        using var cts = new CancellationTokenSource();
        var relay = new OutboxRelay(infra.Db, new TimingPublisher(published), NullLogger<OutboxRelay>.Instance, options);
        await infra.ExecuteAsync("update outbox set published_at = now() where published_at is null");
        await relay.StartAsync(cts.Token);
        await Task.Delay(500); // let it reach its idle wait

        var latencies = new List<TimeSpan>();
        var random = new Random(42);
        try
        {
            for (var i = 0; i < rows; i++)
            {
                await Task.Delay(random.Next(50, 250)); // commits land at random points of the poll cycle
                var id = Guid.NewGuid();
                await using (var conn = await infra.Db.OpenConnectionAsync())
                await using (var tx = await conn.BeginTransactionAsync())
                {
                    await InsertAsync(conn, tx, id);
                    await tx.CommitAsync();
                }
                var committed = Stopwatch.GetTimestamp();
                var deadline = DateTime.UtcNow.AddSeconds(30);
                while (!published.ContainsKey(id))
                {
                    if (DateTime.UtcNow > deadline) throw new TimeoutException("row was not published");
                    await Task.Delay(1);
                }
                var latency = Stopwatch.GetElapsedTime(committed, published[id]);
                if (latency > TimeSpan.FromMilliseconds(250)) output.WriteLine($"  outlier: row {i} took {latency.TotalMilliseconds:F0} ms (listen={options.ListenForNotifications})");
                latencies.Add(latency);
            }
        }
        finally
        {
            await relay.StopAsync(default);
        }
        return latencies;
    }

    private static string Describe(List<TimeSpan> l)
    {
        var ms = l.Select(x => Math.Max(0, x.TotalMilliseconds)).Order().ToList();
        double P(double p) => ms[(int)Math.Min(ms.Count - 1, Math.Ceiling(p * ms.Count) - 1)];
        return $"median {P(0.5):F1} ms, p95 {P(0.95):F1} ms, max {ms[^1]:F1} ms ({ms.Count} rows)";
    }

    private static async Task InsertAsync(NpgsqlConnection conn, NpgsqlTransaction tx, Guid id)
    {
        await using var cmd = new NpgsqlCommand("insert into outbox (id, stream_id, type, payload) values ($1, $2, 'LatencyProbe', '{}')", conn, tx);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(Guid.NewGuid());
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<double> InsertThroughputAsync(bool withNotify, int writers, int perWriter)
    {
        var table = $"notify_cost_{Guid.NewGuid():N}";
        await infra.ExecuteAsync($"create table {table} (id bigint generated always as identity primary key, payload text not null)");
        if (withNotify)
            await infra.ExecuteAsync($"create trigger {table}_notify after insert on {table} for each statement execute function outbox_notify()");
        var clock = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, writers).Select(async _ =>
        {
            await using var conn = await infra.Db.OpenConnectionAsync();
            for (var i = 0; i < perWriter; i++)
            {
                await using var tx = await conn.BeginTransactionAsync();
                await using (var cmd = new NpgsqlCommand($"insert into {table} (payload) values ('x')", conn, tx)) await cmd.ExecuteNonQueryAsync();
                await tx.CommitAsync();
            }
        }));
        clock.Stop();
        await infra.ExecuteAsync($"drop table {table}");
        return writers * perWriter / clock.Elapsed.TotalSeconds;
    }

    private sealed class TimingPublisher(ConcurrentDictionary<Guid, long> published) : IMessagePublisher
    {
        public Task PublishAsync(OutboxMessage message, CancellationToken ct)
        {
            published.TryAdd(message.Id, Stopwatch.GetTimestamp());
            return Task.CompletedTask;
        }
    }

    /// <summary>A TCP proxy in front of PostgreSQL that can stop forwarding on the connections that ran LISTEN, without closing them.</summary>
    private sealed class ListenerCuttingProxy : IDisposable
    {
        private readonly NpgsqlConnectionStringBuilder _server;
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly ConcurrentBag<Link> _links = [];

        private sealed class Link
        {
            public volatile bool Listens;
            public volatile bool Cut;
        }

        public ListenerCuttingProxy(string connectionString)
        {
            _server = new NpgsqlConnectionStringBuilder(connectionString);
            _listener.Start();
            _ = AcceptAsync();
        }

        // No encryption, so the proxy can recognise LISTEN.
        public string ConnectionString => new NpgsqlConnectionStringBuilder(_server.ConnectionString)
        {
            Host = "127.0.0.1", Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
            SslMode = SslMode.Disable, GssEncryptionMode = GssEncryptionMode.Disable,
        }.ConnectionString;

        /// <summary>Connections that sent LISTEN and are not cut.</summary>
        public int Listeners => _links.Count(l => l.Listens && !l.Cut);

        /// <summary>How long a LISTEN is held back before it goes to the server.</summary>
        public TimeSpan ListenDelay { get; set; }

        /// <summary>Returns how many connections it cut.</summary>
        public int CutListeners()
        {
            var listening = _links.Where(l => l.Listens && !l.Cut).ToList();
            foreach (var link in listening) link.Cut = true;
            return listening.Count;
        }

        public void Dispose() => _listener.Dispose();

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync();
                    var server = new TcpClient();
                    await server.ConnectAsync(_server.Host!, _server.Port);
                    var link = new Link();
                    _links.Add(link);
                    _ = ForwardAsync(client, server, link, fromClient: true);
                    _ = ForwardAsync(server, client, link, fromClient: false);
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException) { } // the test is over
        }

        private async Task ForwardAsync(TcpClient from, TcpClient to, Link link, bool fromClient)
        {
            var buffer = new byte[8192];
            try
            {
                int read;
                while ((read = await from.GetStream().ReadAsync(buffer)) > 0)
                {
                    if (fromClient && Encoding.ASCII.GetString(buffer, 0, read).Contains("listen outbox"))
                    {
                        link.Listens = true;
                        await Task.Delay(ListenDelay);
                    }
                    if (!link.Cut) await to.GetStream().WriteAsync(buffer.AsMemory(0, read));
                }
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException) { }
            from.Dispose();
            to.Dispose();
        }
    }
}
