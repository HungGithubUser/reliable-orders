using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Testcontainers.ServiceBus;
using Xunit.Abstractions;

namespace AzureServiceBus.Tests;

// Azure Service Bus sessions: what happens when a handler outlives the session lock?
// Azure.Messaging.ServiceBus ServiceBusSessionProcessor against the Service Bus emulator 2.0.1 (Testcontainers.ServiceBus).
// Session queues (RequiresSession true), LockDuration 5 s, MaxDeliveryCount 10. One session "s1" holds m1, m2, m3 (in that order).
// The handler of m1 works 8 s on its first delivery (longer than the lock); every other delivery works 0.3 s.
public sealed class ServiceBusSessionLockLostTests(ServiceBusSessionLockLostTests.Emulator emulator, ITestOutputHelper output)
    : IClassFixture<ServiceBusSessionLockLostTests.Emulator>
{
    const string NoRenewQueue = "sess-no-renewal";
    const string DefaultQueue = "sess-default-renewal";
    const string CompeteQueue = "sess-two-processors";
    const string GuardQueue = "sess-two-processors-guard";
    const string ReceiverQueue = "sess-plain-receiver";
    const string Image = "mcr.microsoft.com/azure-messaging/servicebus-emulator:2.0.1";
    static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(5);
    static readonly TimeSpan SlowWork = TimeSpan.FromSeconds(8);
    const int MaxDeliveryCount = 10;
    static readonly string[] Bodies = ["m1", "m2", "m3"];

    public sealed class Emulator : IAsyncLifetime
    {
        public ServiceBusContainer Container { get; private set; } = null!;
        public double StartSeconds { get; private set; }

        public async Task InitializeAsync()
        {
            var config = Path.Combine(Path.GetTempPath(), $"sb-emulator-{Guid.NewGuid():N}.json");
            await File.WriteAllTextAsync(config, Config());
            // The Service Bus emulator is for local development and testing only: no SLA, not for production workloads.
            // Running this test accepts the emulator license (Microsoft Software License Terms) on your behalf; the Testcontainers module also starts SQL Server with ACCEPT_EULA=Y.
            Container = new ServiceBusBuilder(Image)
                .WithAcceptLicenseAgreement(true)
                .WithConfig(config)
                .Build();
            var sw = Stopwatch.StartNew();
            await Container.StartAsync();
            StartSeconds = sw.Elapsed.TotalSeconds;
        }

        public async Task DisposeAsync() => await Container.DisposeAsync();

        static string Queue(string name) => $$"""
            {
              "Name": "{{name}}",
              "Properties": {
                "DeadLetteringOnMessageExpiration": false,
                "DefaultMessageTimeToLive": "PT1H",
                "DuplicateDetectionHistoryTimeWindow": "PT20S",
                "ForwardDeadLetteredMessagesTo": "",
                "ForwardTo": "",
                "LockDuration": "PT{{(int)LockDuration.TotalSeconds}}S",
                "MaxDeliveryCount": {{MaxDeliveryCount}},
                "RequiresDuplicateDetection": false,
                "RequiresSession": true
              }
            }
            """;

        static string Config() => $$"""
            {
              "UserConfig": {
                "Namespaces": [
                  {
                    "Name": "sbemulatorns",
                    "Queues": [ {{Queue(NoRenewQueue)}}, {{Queue(DefaultQueue)}}, {{Queue(CompeteQueue)}}, {{Queue(GuardQueue)}}, {{Queue(ReceiverQueue)}} ],
                    "Topics": []
                  }
                ],
                "Logging": { "Type": "Console" }
              }
            }
            """;
    }

    record Rec(string Proc, string Body, int Dc, double Start, double End, string Complete, string SideEffect);

    sealed class Scenario(bool guard)
    {
        readonly Stopwatch clock = Stopwatch.StartNew();
        readonly object gate = new();
        int lastSeq;
        public readonly ConcurrentQueue<Rec> Recs = new();
        public readonly ConcurrentQueue<string> Commits = new();   // side effects, in the order they happened
        public readonly ConcurrentQueue<string> LockLost = new();
        public readonly ConcurrentQueue<string> Errors = new();
        public readonly ConcurrentQueue<string> Extra = new();   // lab only: extra log lines
        public double Now => clock.Elapsed.TotalSeconds;
        public int CompletedOk => Recs.Where(r => r.Complete == "ok").Select(r => r.Body).Distinct().Count();

        public ServiceBusSessionProcessor Create(ServiceBusClient client, string queue, string name, TimeSpan renewal)
        {
            var p = client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
            {
                MaxConcurrentSessions = 1,
                MaxConcurrentCallsPerSession = 1,
                AutoCompleteMessages = false,
                MaxAutoLockRenewalDuration = renewal,
                SessionIdleTimeout = TimeSpan.FromSeconds(3),
            });
            p.ProcessMessageAsync += async args =>
            {
                var body = args.Message.Body.ToString();
                var seq = Convert.ToInt32(args.Message.ApplicationProperties["seq"]);
                var dc = args.Message.DeliveryCount;
                var start = Now;
                args.SessionLockLostAsync += e =>
                {
                    LockLost.Enqueue($"{name} {body} at {Now:0.0} s ({e.Exception?.GetType().Name ?? "lock expired"})");
                    return Task.CompletedTask;
                };
                await Task.Delay(body == "m1" && dc == 1 ? SlowWork : TimeSpan.FromMilliseconds(300));
                Extra.Enqueue($"{name} {body} DeliveryCount {dc}: work done at {Now:0.00} s, args.CancellationToken cancelled: {args.CancellationToken.IsCancellationRequested}");

                string effect;
                lock (gate)
                {
                    // seq is a per-session counter the sender stamps (not the broker's SequenceNumber).
                    // Check and write happen under one lock: in production, one conditional update.
                    if (guard && seq <= lastSeq) effect = $"skipped duplicate (seq {seq}, last applied {lastSeq})";
                    else if (guard && seq > lastSeq + 1) throw new InvalidOperationException($"gap: seq {seq} after {lastSeq}; abandon, do not skip");
                    else { lastSeq = seq; Commits.Enqueue(body); effect = "applied"; }
                }
                string complete;
                try { await args.CompleteMessageAsync(args.Message); complete = "ok"; }
                catch (ServiceBusException e) { complete = $"ServiceBusException Reason={e.Reason}"; }
                catch (Exception e) { complete = e.GetType().Name; }
                Extra.Enqueue($"{name} {body} DeliveryCount {dc}: complete returned at {Now:0.00} s: {complete}, args.CancellationToken cancelled: {args.CancellationToken.IsCancellationRequested}");
                Recs.Enqueue(new Rec(name, body, dc, start, Now, complete, effect));
            };
            p.ProcessErrorAsync += e =>
            {
                if (Errors.Count < 3) Extra.Enqueue($"{name} ProcessErrorAsync at {Now:0.00} s: {e.ErrorSource} {e.Exception.GetType().Name} {(e.Exception as ServiceBusException)?.Reason}");
                Errors.Enqueue($"{name} {e.ErrorSource}: {e.Exception.GetType().Name} {(e.Exception as ServiceBusException)?.Reason} {e.Exception.Message.Split((char)10)[0]}");
                return Task.CompletedTask;
            };
            return p;
        }

        public async Task WaitUntilAllCompleted(TimeSpan timeout)
        {
            var sw = Stopwatch.StartNew();
            while (CompletedOk < Bodies.Length && sw.Elapsed < timeout) await Task.Delay(250);
        }
    }

    static async Task SendAll(ServiceBusClient client, string queue)
    {
        await using var sender = client.CreateSender(queue);
        for (var i = 0; i < Bodies.Length; i++)
            await sender.SendMessageAsync(new ServiceBusMessage(Bodies[i])
            {
                MessageId = Bodies[i],
                SessionId = "s1",
                ApplicationProperties = { ["seq"] = i + 1 },
            });
    }

    void Report(string title, Scenario s)
    {
        output.WriteLine($"{title} (emulator started in {emulator.StartSeconds:0.0} s; lock {LockDuration.TotalSeconds:0} s, m1 first delivery works {SlowWork.TotalSeconds:0} s, others 0.3 s)");
        foreach (var r in s.Recs.OrderBy(r => r.End))
            output.WriteLine($"  {r.Proc} {r.Body} DeliveryCount {r.Dc}: {r.Start:0.0}-{r.End:0.0} s, side effect {r.SideEffect}, complete: {r.Complete}");
        output.WriteLine($"  side effects in order: {string.Join(", ", s.Commits)}");
        output.WriteLine($"  SessionLockLostAsync events: {s.LockLost.Count}{(s.LockLost.IsEmpty ? "" : ": " + string.Join("; ", s.LockLost))}");
        output.WriteLine($"  lab: Azure.Messaging.ServiceBus {System.Diagnostics.FileVersionInfo.GetVersionInfo(typeof(ServiceBusClient).Assembly.Location).ProductVersion}");
        foreach (var x in s.Extra) output.WriteLine($"  lab: {x}");
        output.WriteLine($"  ProcessErrorAsync calls: {s.Errors.Count}{(s.Errors.IsEmpty ? "" : ", distinct: " + string.Join(" | ", s.Errors.Distinct()))}");
    }

    [Fact]
    public async Task Handler_slower_than_session_lock_without_renewal()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        var s = new Scenario(guard: false);
        await using var processor = s.Create(client, NoRenewQueue, "A", TimeSpan.Zero);  // renewal off
        await SendAll(client, NoRenewQueue);
        await processor.StartProcessingAsync();
        await s.WaitUntilAllCompleted(TimeSpan.FromSeconds(30));  // the handler is done at 8 s; 22 s more to see a redelivery
        await processor.StopProcessingAsync();
        Report("Session processor, renewal off", s);

        // The handler ran past the lock: the SDK flagged the lost session lock at ~5 s and closed the session receiver, so
        // the complete in the handler throws ObjectDisposedException (not a ServiceBusException). The side effect happened.
        var rec = Assert.Single(s.Recs);
        Assert.Equal(("m1", 1, "applied", "ObjectDisposedException"), (rec.Body, rec.Dc, rec.SideEffect, rec.Complete));
        Assert.Single(s.LockLost);
        Assert.Equal(new[] { "m1" }, s.Commits);
        // Measured: within 30 s the processor did not deliver m1 again nor anything else of the session (m2, m3 stay queued);
        // its receive loop only reports ObjectDisposedException through ProcessErrorAsync.
        Assert.NotEmpty(s.Errors);
        Assert.All(s.Errors, e => Assert.StartsWith("A Receive: ObjectDisposedException", e));
    }

    [Fact]
    public async Task Handler_slower_than_session_lock_with_default_renewal()
    {
        var options = new ServiceBusSessionProcessorOptions();
        Assert.Equal(TimeSpan.FromMinutes(5), options.MaxAutoLockRenewalDuration);  // the default, untouched
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        var s = new Scenario(guard: false);
        await using var processor = s.Create(client, DefaultQueue, "A", options.MaxAutoLockRenewalDuration);
        await SendAll(client, DefaultQueue);
        await processor.StartProcessingAsync();
        await s.WaitUntilAllCompleted(TimeSpan.FromSeconds(60));
        await processor.StopProcessingAsync();
        Report("Session processor, default renewal (5 min)", s);

        var recs = s.Recs.OrderBy(r => r.End).ToArray();
        Assert.Equal(Bodies, recs.Select(r => r.Body));
        Assert.All(recs, r => { Assert.Equal(1, r.Dc); Assert.Equal("ok", r.Complete); });
        Assert.Equal(Bodies, s.Commits);
        Assert.Empty(s.LockLost);
        Assert.Empty(s.Errors);
    }

    [Fact]
    public async Task Two_processors_compete_for_the_session_after_lock_loss()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        var s = new Scenario(guard: false);
        await using var a = s.Create(client, CompeteQueue, "A", TimeSpan.Zero);
        await using var b = s.Create(client, CompeteQueue, "B", TimeSpan.Zero);
        await SendAll(client, CompeteQueue);
        await a.StartProcessingAsync();
        await Task.Delay(1000);  // A has the session and is inside m1
        await b.StartProcessingAsync();
        await s.WaitUntilAllCompleted(TimeSpan.FromSeconds(60));
        await Task.WhenAll(a.StopProcessingAsync(), b.StopProcessingAsync());
        Report("Two session processors, renewal off", s);

        // A loses the session lock at ~5 s; B takes the session and runs m1 (DeliveryCount 2), m2, m3 while A is still inside m1.
        var recs = s.Recs.ToArray();
        var a1 = Assert.Single(recs, r => r.Proc == "A");
        var bs = recs.Where(r => r.Proc == "B").OrderBy(r => r.End).ToArray();
        Assert.Equal(("m1", 1, "ObjectDisposedException"), (a1.Body, a1.Dc, a1.Complete));
        Assert.Equal(Bodies, bs.Select(r => r.Body));
        Assert.Equal(new[] { 2, 1, 1 }, bs.Select(r => r.Dc));
        Assert.All(bs, r => Assert.Equal("ok", r.Complete));
        Assert.True(bs[1].End < a1.End);                              // m2 finished before the earlier delivery of m1 finished
        Assert.Equal(new[] { "m1", "m2", "m3", "m1" }, s.Commits);    // m1 twice, the second time after m3: order broken
        Assert.Single(s.LockLost);
    }

    [Fact]
    public async Task Ordered_idempotent_guard_under_lock_loss()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        var s = new Scenario(guard: true);
        await using var a = s.Create(client, GuardQueue, "A", TimeSpan.Zero);
        await using var b = s.Create(client, GuardQueue, "B", TimeSpan.Zero);
        await SendAll(client, GuardQueue);
        await a.StartProcessingAsync();
        await Task.Delay(1000);
        await b.StartProcessingAsync();
        await s.WaitUntilAllCompleted(TimeSpan.FromSeconds(60));
        await Task.WhenAll(a.StopProcessingAsync(), b.StopProcessingAsync());
        Report("Two session processors, renewal off, handler guards on last applied seq", s);

        Assert.Equal(Bodies, s.Commits);                              // each message applied once, in order
        var a1 = Assert.Single(s.Recs, r => r.Proc == "A");
        Assert.StartsWith("skipped", a1.SideEffect);                   // the stale first delivery of m1 was recognised and dropped
        Assert.Equal("ObjectDisposedException", a1.Complete);
    }

    [Fact]
    public async Task Plain_session_receiver_complete_after_lock_expiry()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        await SendAll(client, ReceiverQueue);
        await using var receiver = await client.AcceptNextSessionAsync(ReceiverQueue);
        var m1 = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        output.WriteLine($"received {m1!.Body} DeliveryCount {m1.DeliveryCount}, session lock for {(receiver.SessionLockedUntil - DateTimeOffset.UtcNow).TotalSeconds:0.0} s");
        await Task.Delay(LockDuration + TimeSpan.FromSeconds(1));
        // Measured: the broker closes the session link when the lock expires, the SDK receiver is closed too, and the
        // calls fail with ObjectDisposedException, not ServiceBusException(SessionLockLost).
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => receiver.CompleteMessageAsync(m1));
        output.WriteLine($"complete after expiry: {ex.GetType().Name} {(ex as ServiceBusException)?.Reason}: {ex.Message.Split((char)10)[0]}");
        var renew = await Assert.ThrowsAnyAsync<Exception>(() => receiver.RenewSessionLockAsync());
        output.WriteLine($"renew after expiry: {renew.GetType().Name} {(renew as ServiceBusException)?.Reason}");
        Assert.IsType<ObjectDisposedException>(ex);
        Assert.IsType<ObjectDisposedException>(renew);

        // A new receiver gets the session back, m1 first (DeliveryCount 2).
        await using var second = await client.AcceptNextSessionAsync(ReceiverQueue);
        var again = await second.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        output.WriteLine($"second receiver: {again!.Body} DeliveryCount {again.DeliveryCount}");
        Assert.Equal(("m1", 2), (again.Body.ToString(), again.DeliveryCount));
    }
}
