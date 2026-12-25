using System.Collections.Concurrent;
using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Testcontainers.ServiceBus;
using Xunit.Abstractions;

namespace AzureServiceBus.Tests;

// Azure Service Bus peek-lock with a handler that is slower than the queue's lock duration.
// Azure.Messaging.ServiceBus 7.21.0, ServiceBusProcessor, against the Service Bus emulator 2.0.1 (Testcontainers.ServiceBus).
// Three queues with LockDuration 5 s and MaxDeliveryCount 10:
//  1. Renewal off (MaxAutoLockRenewalDuration = TimeSpan.Zero), MaxConcurrentCalls 4, a handler that works for 8 s and then
//     calls CompleteMessageAsync itself. Is the message handed to a second handler while the first is still working?
//  2. The default MaxAutoLockRenewalDuration (5 minutes in ServiceBusProcessorOptions.cs), a handler that works for 12 s.
//  3. A handler that always throws: the processor abandons, the delivery count goes up, and then the dead-letter queue.
public sealed class ServiceBusPeekLockSlowHandlerTests(ServiceBusPeekLockSlowHandlerTests.Emulator emulator, ITestOutputHelper output)
    : IClassFixture<ServiceBusPeekLockSlowHandlerTests.Emulator>
{
    const string NoRenewQueue = "slow-no-renewal";
    const string RenewQueue = "slow-default-renewal";
    const string PoisonQueue = "always-throws";
    const string Image = "mcr.microsoft.com/azure-messaging/servicebus-emulator:2.0.1";
    static readonly TimeSpan LockDuration = TimeSpan.FromSeconds(5);
    const int MaxDeliveryCount = 10;

    public sealed class Emulator : IAsyncLifetime
    {
        public ServiceBusContainer Container { get; private set; } = null!;
        public double StartSeconds { get; private set; }

        public async Task InitializeAsync()
        {
            var config = Path.Combine(Path.GetTempPath(), $"sb-emulator-{Guid.NewGuid():N}.json");
            await File.WriteAllTextAsync(config, Config());
            // The Service Bus emulator is for local development and testing only: no SLA, not for production workloads
            // (Microsoft Learn, "Azure Service Bus emulator overview"). Running this test accepts the emulator license (Microsoft Software License Terms) on your behalf; the Testcontainers module also starts SQL Server with ACCEPT_EULA=Y.
            // The module also starts the SQL Server container the emulator needs.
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
                "RequiresSession": false
              }
            }
            """;

        static string Config() => $$"""
            {
              "UserConfig": {
                "Namespaces": [
                  {
                    "Name": "sbemulatorns",
                    "Queues": [ {{Queue(NoRenewQueue)}}, {{Queue(RenewQueue)}}, {{Queue(PoisonQueue)}} ],
                    "Topics": []
                  }
                ],
                "Logging": { "Type": "Console" }
              }
            }
            """;
    }

    record Start(int Handler, double At, int DeliveryCount, double LockedFor);
    record Finish(int Handler, double At, string Complete);

    sealed class Run
    {
        readonly Stopwatch clock = Stopwatch.StartNew();
        int handlers, running;
        public int MaxRunning;
        public int SideEffects;
        public readonly ConcurrentQueue<Start> Starts = new();
        public readonly ConcurrentQueue<Finish> Finishes = new();
        public readonly ConcurrentQueue<string> LockLostEvents = new();
        public readonly ConcurrentQueue<string> Errors = new();
        public double Now => clock.Elapsed.TotalSeconds;

        public int Begin(ProcessMessageEventArgs args)
        {
            var n = Interlocked.Increment(ref handlers);
            var r = Interlocked.Increment(ref running);
            lock (Starts) MaxRunning = Math.Max(MaxRunning, r);
            Starts.Enqueue(new Start(n, Now, args.Message.DeliveryCount, (args.Message.LockedUntil - DateTimeOffset.UtcNow).TotalSeconds));
            args.MessageLockLostAsync += e =>
            {
                LockLostEvents.Enqueue($"handler {n} at {Now:0.0} s ({e.Exception?.GetType().Name ?? "lock expired"})");
                return Task.CompletedTask;
            };
            return n;
        }

        public void End() => Interlocked.Decrement(ref running);

        public Task OnError(ProcessErrorEventArgs e)
        {
            Errors.Enqueue($"{e.ErrorSource}: {e.Exception.GetType().Name} {(e.Exception as ServiceBusException)?.Reason}");
            return Task.CompletedTask;
        }
    }

    static async Task<ServiceBusReceivedMessage?> WaitForDeadLetter(ServiceBusClient client, string queue, TimeSpan timeout)
    {
        await using var dlq = client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (await dlq.PeekMessageAsync() is { } m) return m;
            await Task.Delay(500);
        }
        return null;
    }

    static async Task<ServiceBusReceivedMessage?> PeekMain(ServiceBusClient client, string queue)
    {
        await using var receiver = client.CreateReceiver(queue);
        return await receiver.PeekMessageAsync();
    }

    void Report(string title, Run run, double elapsed)
    {
        output.WriteLine($"{title} (emulator started in {emulator.StartSeconds:0.0} s)");
        output.WriteLine($"  handler starts: {run.Starts.Count}, max running at once: {run.MaxRunning}, side effects: {run.SideEffects}, in {elapsed:0.0} s");
        foreach (var s in run.Starts)
            output.WriteLine($"  start handler {s.Handler} at {s.At:0.0} s, DeliveryCount {s.DeliveryCount}, lock left {s.LockedFor:0.0} s");
        foreach (var f in run.Finishes)
            output.WriteLine($"  finish handler {f.Handler} at {f.At:0.0} s, complete: {f.Complete}");
        output.WriteLine($"  MessageLockLostAsync events: {run.LockLostEvents.Count}{(run.LockLostEvents.IsEmpty ? "" : ": " + string.Join(", ", run.LockLostEvents))}");
        output.WriteLine($"  ProcessErrorAsync calls: {run.Errors.Count}{(run.Errors.IsEmpty ? "" : ", distinct: " + string.Join(" | ", run.Errors.Distinct()))}");
    }

    static string Describe(ServiceBusReceivedMessage? m) => m is null ? "none" :
        $"MessageId={m.MessageId} DeliveryCount={m.DeliveryCount} DeadLetterReason={m.DeadLetterReason} DeadLetterErrorDescription={m.DeadLetterErrorDescription} DeadLetterSource={m.DeadLetterSource ?? "null"}";

    [Fact]
    public async Task Slow_handler_without_lock_renewal()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        await using var sender = client.CreateSender(NoRenewQueue);
        var run = new Run();
        var work = TimeSpan.FromSeconds(8);  // longer than the 5 s lock

        await using var processor = client.CreateProcessor(NoRenewQueue, new ServiceBusProcessorOptions
        {
            MaxAutoLockRenewalDuration = TimeSpan.Zero,  // renewal off
            MaxConcurrentCalls = 4,
            AutoCompleteMessages = false,
        });
        processor.ProcessMessageAsync += async args =>
        {
            var n = run.Begin(args);
            try
            {
                await Task.Delay(work);
                Interlocked.Increment(ref run.SideEffects);  // the work is done: think "card charged"
                string outcome;
                try { await args.CompleteMessageAsync(args.Message); outcome = "ok"; }
                catch (ServiceBusException e) { outcome = $"ServiceBusException Reason={e.Reason}"; }
                run.Finishes.Enqueue(new Finish(n, run.Now, outcome));
            }
            finally { run.End(); }
        };
        processor.ProcessErrorAsync += run.OnError;

        await sender.SendMessageAsync(new ServiceBusMessage("order-1") { MessageId = "order-1" });
        await processor.StartProcessingAsync();
        var dead = await WaitForDeadLetter(client, NoRenewQueue, TimeSpan.FromSeconds(120));
        var deadAt = run.Now;
        await processor.StopProcessingAsync();  // waits for handlers still running
        var main = await PeekMain(client, NoRenewQueue);

        Report($"Renewal off, lock {LockDuration.TotalSeconds:0} s, handler works {work.TotalSeconds:0} s, MaxConcurrentCalls 4", run, deadAt);
        output.WriteLine($"  dead-lettered at {deadAt:0.0} s: {Describe(dead)}");
        output.WriteLine($"  main queue after: {Describe(main)}");

        var starts = run.Starts.ToArray();
        var finishes = run.Finishes.ToArray();
        // A second handler got the same message while the first was still working.
        Assert.True(starts.Length >= 2);
        Assert.True(starts[1].At < starts[0].At + work.TotalSeconds);
        Assert.True(run.MaxRunning >= 2);
        // Every handler did the work, and none could complete: the lock it held had expired.
        Assert.Equal(starts.Length, run.SideEffects);
        Assert.Equal(starts.Length, finishes.Length);
        Assert.All(finishes, f => Assert.Equal($"ServiceBusException Reason={ServiceBusFailureReason.MessageLockLost}", f.Complete));
        Assert.Equal(finishes.Length, run.LockLostEvents.Count);   // the SDK timer flagged every expired lock
        Assert.Empty(run.Errors);                                   // the handler caught the failed complete itself
        // DeliveryCount 1, 2, ... MaxDeliveryCount, then the dead-letter queue.
        Assert.Equal(Enumerable.Range(1, MaxDeliveryCount), starts.Select(s => s.DeliveryCount));
        Assert.NotNull(dead);
        Assert.Equal("MaxDeliveryCountExceeded", dead.DeadLetterReason);
        Assert.Null(main);
    }

    [Fact]
    public async Task Slow_handler_with_default_lock_renewal()
    {
        var options = new ServiceBusProcessorOptions { MaxConcurrentCalls = 4, AutoCompleteMessages = false };
        Assert.Equal(TimeSpan.FromMinutes(5), options.MaxAutoLockRenewalDuration);  // the default, untouched

        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        await using var sender = client.CreateSender(RenewQueue);
        var run = new Run();
        var work = TimeSpan.FromSeconds(12);  // more than two lock durations
        var lockedUntilValues = new List<DateTimeOffset>();

        await using var processor = client.CreateProcessor(RenewQueue, options);
        processor.ProcessMessageAsync += async args =>
        {
            var n = run.Begin(args);
            try
            {
                var sw = Stopwatch.StartNew();
                while (sw.Elapsed < work)
                {
                    lock (lockedUntilValues)
                        if (lockedUntilValues.Count == 0 || lockedUntilValues[^1] != args.Message.LockedUntil)
                            lockedUntilValues.Add(args.Message.LockedUntil);
                    await Task.Delay(250);
                }
                Interlocked.Increment(ref run.SideEffects);
                string outcome;
                try { await args.CompleteMessageAsync(args.Message); outcome = "ok"; }
                catch (ServiceBusException e) { outcome = $"ServiceBusException Reason={e.Reason}"; }
                run.Finishes.Enqueue(new Finish(n, run.Now, outcome));
            }
            finally { run.End(); }
        };
        processor.ProcessErrorAsync += run.OnError;

        await sender.SendMessageAsync(new ServiceBusMessage("order-2") { MessageId = "order-2" });
        await processor.StartProcessingAsync();
        var sw = Stopwatch.StartNew();
        while (run.Finishes.IsEmpty && sw.Elapsed < TimeSpan.FromSeconds(60)) await Task.Delay(250);
        await Task.Delay(LockDuration * 2);  // would a second delivery still turn up?
        var elapsed = run.Now;
        await processor.StopProcessingAsync();
        var main = await PeekMain(client, RenewQueue);
        var dead = await WaitForDeadLetter(client, RenewQueue, TimeSpan.FromSeconds(1));

        Report($"Default renewal ({options.MaxAutoLockRenewalDuration.TotalMinutes:0} min), lock {LockDuration.TotalSeconds:0} s, handler works {work.TotalSeconds:0} s", run, elapsed);
        var first = lockedUntilValues[0];
        output.WriteLine($"  LockedUntil values seen in the handler: {lockedUntilValues.Count}, as seconds after the first: {string.Join(", ", lockedUntilValues.Select(v => (v - first).TotalSeconds.ToString("0.0")))}");
        output.WriteLine($"  main queue after: {Describe(main)}");
        output.WriteLine($"  dead-letter queue after: {Describe(dead)}");

        var start = Assert.Single(run.Starts);
        Assert.Equal(1, start.DeliveryCount);
        Assert.Equal(1, run.SideEffects);
        Assert.Equal("ok", Assert.Single(run.Finishes).Complete);
        Assert.True(lockedUntilValues.Count >= 2);  // the lock was renewed while the handler ran
        Assert.Empty(run.LockLostEvents);
        Assert.Empty(run.Errors);
        Assert.Null(main);
        Assert.Null(dead);
    }

    [Fact]
    public async Task Handler_that_always_throws()
    {
        await using var client = new ServiceBusClient(emulator.Container.GetConnectionString());
        await using var sender = client.CreateSender(PoisonQueue);
        var run = new Run();

        await using var processor = client.CreateProcessor(PoisonQueue, new ServiceBusProcessorOptions());  // all defaults
        processor.ProcessMessageAsync += args =>
        {
            run.Begin(args);
            run.End();
            throw new InvalidOperationException("handler failed");
        };
        processor.ProcessErrorAsync += run.OnError;

        await sender.SendMessageAsync(new ServiceBusMessage("order-3") { MessageId = "order-3" });
        await processor.StartProcessingAsync();
        var dead = await WaitForDeadLetter(client, PoisonQueue, TimeSpan.FromSeconds(60));
        var deadAt = run.Now;
        await Task.Delay(2000);  // any calls after the move?
        await processor.StopProcessingAsync();
        var main = await PeekMain(client, PoisonQueue);

        Report("Handler always throws, processor defaults", run, deadAt);
        output.WriteLine($"  dead-lettered at {deadAt:0.0} s: {Describe(dead)}");
        output.WriteLine($"  main queue after: {Describe(main)}");

        var starts = run.Starts.ToArray();
        Assert.Equal(Enumerable.Range(1, MaxDeliveryCount), starts.Select(s => s.DeliveryCount));
        Assert.Equal(MaxDeliveryCount, run.Errors.Count);
        Assert.All(run.Errors, e => Assert.StartsWith("ProcessMessageCallback: InvalidOperationException", e));
        Assert.NotNull(dead);
        Assert.Equal("MaxDeliveryCountExceeded", dead.DeadLetterReason);
        Assert.Null(main);
    }
}
