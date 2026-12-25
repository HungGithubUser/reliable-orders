using System.Diagnostics;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace Wolverine.Tests;

// What happens, with WolverineFx 7.1.1 on PostgreSQL 17 and RabbitMQ 4.1, when the broker is down while the application
// places orders? Each "request" inserts one order row and publishes OrderPlaced to a RabbitMQ queue.
//  1. RabbitMQ's application is stopped (rabbitmqctl stop_app; the container and its port stay) for 20 s while 200 orders
//     are placed, then started again. Three ways of sending: Wolverine's durable outbox (PersistMessagesWithPostgresql
//     + UseDurableOutboxOnAllSendingEndpoints, order and message in one transaction through IDbContextOutbox<T>), and
//     two without it: Inline, which is Wolverine's default for a RabbitMQ queue, and BufferedInMemory. Without the
//     outbox the order is committed first and the message published after it. Inline is also run with a single order:
//     its retries run one message at a time on a background block, so how many survive depends on the queue behind them.
//  2. With the outbox, a child process places 200 orders while the broker is down and is then killed (SIGKILL), so it
//     never sends them. The broker comes back and a new host (a new node) starts. Who sends the 200 messages, and when?
// The consumer is a plain RabbitMQ.Client BasicGet loop that counts messages by OrderId once everything has settled:
// a duplicate is an OrderId seen twice, a loss is an order row with no message. N = 200 because Wolverine keeps at most
// Endpoint.MaximumEnvelopeRetryStorage = 100 envelopes in memory per sending agent while its circuit is broken.
public sealed class WolverineOutboxBrokerOutageTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int N = 200;
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();

    public Task InitializeAsync() => Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
    public async Task DisposeAsync() { await _postgres.DisposeAsync(); await _rabbit.DisposeAsync(); }

    string Pg => _postgres.GetConnectionString();
    string Amqp => _rabbit.GetConnectionString();

    async Task Ctl(string command)
    {
        var r = await _rabbit.ExecAsync(["rabbitmqctl", command]);
        Assert.True(r.ExitCode == 0, $"rabbitmqctl {command}: {r.Stderr}");
    }

    void Log(string line) => output.WriteLine(line);

    // After the broker is back: poll the queue depth and the outbox until all n messages are in the queue and the outbox
    // is empty (and nothing has changed for 5 s), or nothing has changed for `quietLimit`, or `maxTime` has passed.
    async Task<(double? First, double? All, long Depth, string Trace)> WatchDeliveryAsync(Stopwatch since, int n,
        TimeSpan quietLimit, TimeSpan maxTime)
    {
        double? first = null, all = null;
        long depth = 0, outgoing = 0;
        var lastChange = since.Elapsed;
        var trace = new List<string>();
        while (since.Elapsed < maxTime)
        {
            var d = await Shop.QueueDepthAsync(Amqp);
            var o = await Shop.OutgoingAsync(Pg);
            if (d != depth || o != outgoing || trace.Count == 0)
            {
                lastChange = since.Elapsed;
                trace.Add($"{since.Elapsed.TotalSeconds:0.0}s queue {d} outbox {o}");
            }
            (depth, outgoing) = (d, o);
            if (d > 0) first ??= since.Elapsed.TotalSeconds;
            if (d >= n) all ??= since.Elapsed.TotalSeconds;
            var quiet = since.Elapsed - lastChange;
            if (d >= n && o <= 0 && quiet > TimeSpan.FromSeconds(5)) break;
            if (quiet > quietLimit) break;
            await Task.Delay(250);
        }
        return (first, all, depth, string.Join("; ", trace.Count > 12 ? trace.Take(6).Append("...").Concat(trace.TakeLast(5)) : trace));
    }

    // Which of the orders, numbered in the order they were placed, never got a message: "#1-#100" or "#57".
    static string Missing(IReadOnlyList<Guid> placed, IReadOnlyDictionary<Guid, int> counts)
    {
        var missing = Enumerable.Range(1, placed.Count).Where(i => !counts.ContainsKey(placed[i - 1])).ToList();
        if (missing.Count == 0) return "none";
        var ranges = new List<string>();
        for (var i = 0; i < missing.Count;)
        {
            var j = i;
            while (j + 1 < missing.Count && missing[j + 1] == missing[j] + 1) j++;
            ranges.Add(i == j ? $"#{missing[i]}" : $"#{missing[i]}-#{missing[j]}");
            i = j + 1;
        }
        return string.Join(", ", ranges);
    }

    [Theory]
    [InlineData(SendMode.DurableOutbox, N)]
    [InlineData(SendMode.Inline, N)]
    [InlineData(SendMode.Inline, 1)]
    [InlineData(SendMode.BufferedInMemory, N)]
    public async Task Broker_is_stopped_while_orders_are_placed(SendMode mode, int n)
    {
        var clock = Stopwatch.StartNew();
        var logs = new LogCollector(clock);
        await Shop.CreateOrdersTableAsync(Pg);
        using var host = Shop.BuildHost(Pg, Amqp, mode, logs);
        await host.StartAsync();
        Assert.Equal(0, await Shop.QueueDepthAsync(Amqp));  // the queue exists (AutoProvision) and is empty

        clock.Restart();
        logs.Warnings.Clear(); logs.Interesting.Clear(); logs.Errors = 0;
        await Ctl("stop_app");
        var stoppedAt = clock.Elapsed.TotalSeconds;

        // n requests while the broker is down. What does the caller see?
        var placed = new List<Guid>();
        var exceptions = new Dictionary<string, int>();
        var calls = Stopwatch.StartNew();
        for (var i = 0; i < n; i++)
        {
            var id = Guid.NewGuid();
            placed.Add(id);
            try { await Shop.PlaceOrderAsync(host.Services, mode, id); }
            catch (Exception e)
            {
                var key = $"{e.GetType().Name}: {Shop.Short(e.Message)}";
                exceptions[key] = exceptions.GetValueOrDefault(key) + 1;
            }
        }
        var callSeconds = calls.Elapsed.TotalSeconds;
        var ordersCommitted = await Shop.OrdersAsync(Pg);
        var outboxAfterCalls = await Shop.OutgoingAsync(Pg);
        await Task.Delay(TimeSpan.FromSeconds(3));
        var outboxOwners = mode == SendMode.DurableOutbox ? await Shop.OutgoingByOwnerAsync(Pg) : "n/a";

        // The outage lasts 20 s in all.
        var downFor = TimeSpan.FromSeconds(20) - clock.Elapsed + TimeSpan.FromSeconds(stoppedAt);
        if (downFor > TimeSpan.Zero) await Task.Delay(downFor);
        var outboxBeforeRestart = await Shop.OutgoingAsync(Pg);
        var discardedDuringOutage = logs.Discarded;
        await Ctl("start_app");
        var restarted = Stopwatch.StartNew();
        var restartedAt = clock.Elapsed.TotalSeconds;
        var outageSeconds = restartedAt - stoppedAt;

        var (first, all, depth, trace) = await WatchDeliveryAsync(restarted, n, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(180));
        var counts = await Shop.DrainAsync(Amqp);
        var outboxAtEnd = await Shop.OutgoingAsync(Pg);
        await host.StopAsync();

        var delivered = counts.Values.Sum();
        var distinct = counts.Count;
        var threw = exceptions.Values.Sum();
        Log($"{mode}: {n} orders placed while RabbitMQ was stopped ({outageSeconds:0.0} s outage; broker back at {restartedAt:0.0} s on the log clock)");
        Log($"  caller: {n - threw} calls returned normally, {threw} threw; {n} calls took {callSeconds:0.0} s");
        foreach (var (e, c) in exceptions) Log($"  exception x{c}: {e}");
        Log($"  orders committed: {ordersCommitted}");
        Log($"  outbox rows right after the calls: {outboxAfterCalls}; 3 s later by owner: {outboxOwners}; before restart: {outboxBeforeRestart}");
        Log($"  after restart: first message in queue at {(first is { } f ? $"{f:0.0} s" : "never")}, all {n} at {(all is { } a ? $"{a:0.0} s" : "never")}; queue depth at end {depth}");
        Log($"  consumer: {delivered} messages, {distinct} distinct orders, {delivered - distinct} duplicates, {n - distinct} orders with no message");
        Log($"  orders with no message (numbered in order placed): {Missing(placed, counts)}");
        Log($"  retry block discards logged: {logs.Discarded} ({discardedDuringOutage} before the broker came back)");
        Log($"  outbox rows at end: {outboxAtEnd}");
        Log($"  trace: {trace}");
        Log($"  wolverine log: {logs.Interesting.Count}{(logs.Interesting.IsEmpty ? "" : " " + string.Join(" | ", logs.Interesting.Take(8)))}");
        Log($"  errors logged: {logs.Errors}; warnings/errors first: {string.Join(" | ", logs.Warnings.Take(3))}");

        Assert.Equal(n, ordersCommitted);  // the order rows commit in every mode: the database was never down
        Assert.Equal(0, threw);            // and no caller saw an exception, in any mode
        Assert.Equal(delivered, distinct); // no duplicates
        switch (mode)
        {
            case SendMode.DurableOutbox:
                Assert.Equal(n, outboxAfterCalls);  // every message waited in wolverine_outgoing_envelopes
                Assert.Equal(n, distinct);          // and every one was delivered once the broker came back
                Assert.Equal(0, outboxAtEnd);
                break;
            case SendMode.BufferedInMemory:
                // BufferedSendingAgent keeps at most MaximumEnvelopeRetryStorage (100) envelopes and drops the oldest.
                Assert.Equal(Math.Max(0, n - 100), distinct);
                break;
            case SendMode.Inline:
                // Every message that did not arrive was one the retry block logged as discarded.
                Assert.Equal(n, distinct + logs.Discarded);
                break;
        }
    }

    [Fact]
    public async Task Process_is_killed_after_commit_while_the_broker_is_down()
    {
        await Shop.CreateOrdersTableAsync(Pg);
        var clock = Stopwatch.StartNew();

        var child = Process.Start(new ProcessStartInfo("dotnet",
            ["exec", typeof(Shop).Assembly.Location, "crash-publisher", Pg, Amqp, N.ToString()])
        {
            RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false
        })!;
        var stderr = new List<string>();
        child.ErrorDataReceived += (_, e) => { if (e.Data != null) lock (stderr) stderr.Add(e.Data); };
        child.BeginErrorReadLine();
        try
        {
            async Task<string> ReadLineAsync(int seconds) =>
                await child.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(seconds)) ?? "(eof)";

            Assert.Equal("ready", await ReadLineAsync(90));
            var childStarted = clock.Elapsed.TotalSeconds;
            await Ctl("stop_app");
            await child.StandardInput.WriteLineAsync("go");
            await child.StandardInput.FlushAsync();
            Assert.Equal($"committed {N}", await ReadLineAsync(120));
            await Task.Delay(TimeSpan.FromSeconds(3));  // let the child's sender fail and break its circuit

            var ordersCommitted = await Shop.OrdersAsync(Pg);
            var outboxAtKill = await Shop.OutgoingAsync(Pg);
            var ownersAtKill = await Shop.OutgoingByOwnerAsync(Pg);
            var nodesAtKill = await Shop.NodesAsync(Pg);
            child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync();
            var killed = Stopwatch.StartNew();

            await Ctl("start_app");
            var brokerBackAfter = killed.Elapsed.TotalSeconds;

            // A new node: the same application started again (or another instance of it).
            var logs = new LogCollector(killed);
            using var host = Shop.BuildHost(Pg, Amqp, SendMode.DurableOutbox, logs);
            await host.StartAsync();
            var hostUpAfter = killed.Elapsed.TotalSeconds;
            var nodesAfterStart = await Shop.NodesAsync(Pg);

            // Recovery of a dead node's rows waits for DurabilitySettings.StaleNodeTimeout (1 minute by default), so
            // this waits up to 4 minutes, and tolerates 2 minutes without any change.
            var (first, all, depth, trace) = await WatchDeliveryAsync(killed, N, TimeSpan.FromSeconds(120), TimeSpan.FromSeconds(240));
            var nodesAtEnd = await Shop.NodesAsync(Pg);
            var counts = await Shop.DrainAsync(Amqp);
            var outboxAtEnd = await Shop.OutgoingAsync(Pg);
            await host.StopAsync();

            var delivered = counts.Values.Sum();
            var distinct = counts.Count;
            Log($"Crash: child process placed {N} orders with RabbitMQ stopped, then was killed");
            Log($"  child ready at {childStarted:0.0} s; orders committed: {ordersCommitted}");
            Log($"  outbox at kill: {outboxAtKill} rows, by owner: {ownersAtKill}");
            Log($"  nodes at kill: {nodesAtKill}");
            Log($"  after kill: broker back at {brokerBackAfter:0.0} s, new host started at {hostUpAfter:0.0} s; nodes then: {nodesAfterStart}");
            Log($"  first message in queue at {(first is { } f ? $"{f:0.0} s" : "never")}, all {N} at {(all is { } a ? $"{a:0.0} s" : "never")} after the kill; queue depth at end {depth}");
            Log($"  consumer: {delivered} messages, {distinct} distinct orders, {delivered - distinct} duplicates, {N - distinct} orders with no message");
            Log($"  outbox rows at end: {outboxAtEnd}; nodes at end: {nodesAtEnd}");
            Log($"  trace: {trace}");
            Log($"  wolverine log: {logs.Interesting.Count}{(logs.Interesting.IsEmpty ? "" : " " + string.Join(" | ", logs.Interesting.Take(10)))}");
            Log($"  errors logged: {logs.Errors}; warnings/errors first: {string.Join(" | ", logs.Warnings.Take(3))}");

            Assert.Equal(N, ordersCommitted);
            Assert.Equal(N, outboxAtKill);    // every message waited in the outbox table when the process died
            Assert.Equal(N, distinct);        // and every one of them was delivered by the new node
            Assert.Equal(delivered, distinct);
            Assert.Equal(0, outboxAtEnd);
        }
        finally
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
            lock (stderr) foreach (var line in stderr.Take(5)) Log($"  child stderr: {Shop.Short(line)}");
        }
    }
}
