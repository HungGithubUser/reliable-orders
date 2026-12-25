using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Logging;
using Polly.Timeout;
using Xunit.Abstractions;

namespace HttpResilience.Tests;

// Microsoft.Extensions.Http.Resilience 11.1.0, AddStandardResilienceHandler, one POST /orders per scenario against a real
// Kestrel server on 127.0.0.1 (real sockets, so the attempt timeout really cancels the request and closes the connection).
// The server counts every POST it processes and creates an order each time, unless an Idempotency-Key dedupes it.
// Server faults: slower than the attempt timeout (the handler ignores RequestAborted and commits anyway), 503 or 500 on
// every response after committing, or 503 on the first response only after committing.
// Client timings: Fast = the standard handler's defaults except AttemptTimeout 1 s (default 10 s) and Retry.Delay 100 ms
// (default 2 s), with a slow path of 1.5 s; Defaults = no overrides at all, with a slow path of 12 s.
// The rest of the retry options are always the defaults (3 retries, exponential backoff with jitter, 408/429/5xx/
// HttpRequestException/TimeoutRejectedException). Then the same with Retry.DisableForUnsafeHttpMethods(), and with an
// Idempotency-Key the server checks at the start only, or checks at the start and also enforces as unique when it commits.
public sealed class StandardResilienceDuplicatePostTests(StandardResilienceDuplicatePostTests.OrdersServer server, ITestOutputHelper output)
    : IClassFixture<StandardResilienceDuplicatePostTests.OrdersServer>
{
    public enum Fault { Slow, Always503, Always500, Once503 }
    public enum Retries { StandardDefaults, DisableForUnsafeHttpMethods }
    public enum Key { None, CheckAtStartOnly, CheckAtStartAndUniqueAtCommit }
    public enum Timings { Fast, Defaults }

    static readonly TimeSpan FastAttemptTimeout = TimeSpan.FromSeconds(1);
    static readonly TimeSpan FastRetryDelay = TimeSpan.FromMilliseconds(100);
    static TimeSpan SlowWorkFor(Timings t) => t == Timings.Fast ? TimeSpan.FromMilliseconds(1500) : TimeSpan.FromSeconds(12);

    public sealed record Processed(int Number, string Protocol, double ArrivedAtSeconds, double? CommittedAtSeconds, string? Key,
        bool NewOrder, string OrderId, int Status, bool ClientAborted);

    public sealed class OrdersServer : IAsyncLifetime
    {
        WebApplication? _app;
        public Uri BaseAddress { get; private set; } = null!;

        public Fault Fault;
        public Key KeyMode;
        public TimeSpan SlowWork;
        public Stopwatch Clock = Stopwatch.StartNew();
        int _posts, _inFlight, _responses;
        readonly object _commitLock = new();
        public readonly ConcurrentBag<string> Orders = new();
        public readonly ConcurrentDictionary<string, string> OrderByKey = new();
        public readonly ConcurrentQueue<Processed> Log = new();

        public int Posts => Volatile.Read(ref _posts);
        public int InFlight => Volatile.Read(ref _inFlight);

        public void Reset(Fault fault, Key keyMode, TimeSpan slowWork)
        {
            Fault = fault; KeyMode = keyMode; SlowWork = slowWork;
            Orders.Clear(); OrderByKey.Clear(); Log.Clear();
            _posts = 0; _responses = 0;
            Clock = Stopwatch.StartNew();
        }

        public async Task InitializeAsync()
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.WebHost.UseKestrel().UseUrls("http://127.0.0.1:0");
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            _app = builder.Build();
            _app.MapPost("/orders", Handle);
            await _app.StartAsync();
            var address = _app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            BaseAddress = new Uri(address);
        }

        async Task Handle(HttpContext ctx)
        {
            var number = Interlocked.Increment(ref _posts);
            Interlocked.Increment(ref _inFlight);
            var arrived = Clock.Elapsed.TotalSeconds;
            try
            {
                var key = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault();
                bool newOrder;
                string orderId;
                double? committedAt = null;
                if (key is not null && KeyMode != Key.None && OrderByKey.TryGetValue(key, out var existing))
                {
                    newOrder = false; orderId = existing;
                }
                else
                {
                    // Slow work that does not watch ctx.RequestAborted, like a database call with its own timeout.
                    if (Fault == Fault.Slow) await Task.Delay(SlowWork);
                    lock (_commitLock)
                    {
                        if (key is not null && KeyMode == Key.CheckAtStartAndUniqueAtCommit && OrderByKey.TryGetValue(key, out var committed))
                        {
                            newOrder = false; orderId = committed;
                        }
                        else
                        {
                            newOrder = true; orderId = $"order-{Orders.Count + 1}";
                            Orders.Add(orderId);
                            if (key is not null) OrderByKey.TryAdd(key, orderId);
                            committedAt = Clock.Elapsed.TotalSeconds;
                        }
                    }
                }

                var response = Interlocked.Increment(ref _responses);
                var status = Fault switch
                {
                    Fault.Always503 => 503,
                    Fault.Always500 => 500,
                    Fault.Once503 when response == 1 => 503,
                    _ => newOrder ? 201 : 200,
                };
                Log.Enqueue(new Processed(number, ctx.Request.Protocol, arrived, committedAt, key, newOrder, orderId, status, ctx.RequestAborted.IsCancellationRequested));
                ctx.Response.StatusCode = status;
                await ctx.Response.WriteAsync(orderId);
            }
            finally
            {
                Interlocked.Decrement(ref _inFlight);
            }
        }

        public async Task DisposeAsync() { if (_app is not null) await _app.DisposeAsync(); }
    }

    void Log(string line) => output.WriteLine(line);

    [Theory]
    [InlineData(Fault.Slow, Retries.StandardDefaults, Key.None, Timings.Fast)]
    [InlineData(Fault.Always503, Retries.StandardDefaults, Key.None, Timings.Fast)]
    [InlineData(Fault.Always500, Retries.StandardDefaults, Key.None, Timings.Fast)]
    [InlineData(Fault.Once503, Retries.StandardDefaults, Key.None, Timings.Fast)]
    [InlineData(Fault.Slow, Retries.DisableForUnsafeHttpMethods, Key.None, Timings.Fast)]
    [InlineData(Fault.Always503, Retries.DisableForUnsafeHttpMethods, Key.None, Timings.Fast)]
    [InlineData(Fault.Once503, Retries.DisableForUnsafeHttpMethods, Key.None, Timings.Fast)]
    [InlineData(Fault.Slow, Retries.StandardDefaults, Key.CheckAtStartOnly, Timings.Fast)]
    [InlineData(Fault.Slow, Retries.StandardDefaults, Key.CheckAtStartAndUniqueAtCommit, Timings.Fast)]
    [InlineData(Fault.Always503, Retries.StandardDefaults, Key.CheckAtStartAndUniqueAtCommit, Timings.Fast)]
    [InlineData(Fault.Once503, Retries.StandardDefaults, Key.CheckAtStartAndUniqueAtCommit, Timings.Fast)]
    [InlineData(Fault.Slow, Retries.StandardDefaults, Key.None, Timings.Defaults)]
    [InlineData(Fault.Always503, Retries.StandardDefaults, Key.None, Timings.Defaults)]
    public async Task One_POST_through_the_standard_resilience_handler(Fault fault, Retries retries, Key key, Timings timings)
    {
        server.Reset(fault, key, SlowWorkFor(timings));

        var services = new ServiceCollection();
        services.AddLogging();
        var clientLog = new ConcurrentQueue<string>();
        var callClock = new Stopwatch();
        services.AddHttpClient("orders", c => c.BaseAddress = server.BaseAddress)
            .AddStandardResilienceHandler(o =>
            {
                if (timings == Timings.Fast)
                {
                    o.AttemptTimeout.Timeout = FastAttemptTimeout;
                    o.Retry.Delay = FastRetryDelay;
                }
                if (retries == Retries.DisableForUnsafeHttpMethods) o.Retry.DisableForUnsafeHttpMethods();
                o.Retry.OnRetry = args =>
                {
                    var outcome = args.Outcome.Exception?.GetType().Name ?? $"HTTP {(int)args.Outcome.Result!.StatusCode}";
                    clientLog.Enqueue($"OnRetry at {callClock.Elapsed.TotalSeconds:F2} s: attempt {args.AttemptNumber + 1} ended with {outcome}, next attempt in {args.RetryDelay.TotalMilliseconds:F0} ms");
                    return default;
                };
            });
        await using var provider = services.BuildServiceProvider();
        var client = provider.GetRequiredService<IHttpClientFactory>().CreateClient("orders");

        using var request = new HttpRequestMessage(HttpMethod.Post, "/orders") { Content = new StringContent("{\"sku\":\"book\"}") };
        if (key != Key.None) request.Headers.Add("Idempotency-Key", Guid.NewGuid().ToString());

        Exception? error = null;
        int? status = null;
        string? body = null;
        server.Clock = Stopwatch.StartNew();
        callClock.Start();
        try
        {
            using var response = await client.SendAsync(request);
            status = (int)response.StatusCode;
            body = await response.Content.ReadAsStringAsync();
        }
        catch (Exception ex)
        {
            error = ex;
        }
        var callSeconds = callClock.Elapsed.TotalSeconds;
        var callerSaw = error is null ? $"HTTP {status} body={body}" : $"{error.GetType().Name}: {error.Message}";

        // Wait for server work the client already gave up on.
        var drain = Stopwatch.StartNew();
        while (server.InFlight > 0 && drain.Elapsed < TimeSpan.FromSeconds(20)) await Task.Delay(50);
        await Task.Delay(100);

        var log = server.Log.OrderBy(p => p.Number).ToList();
        Log($"Scenario: fault {fault}, retries {retries}, idempotency key {key}, timings {timings} (server slow work {SlowWorkFor(timings).TotalSeconds:F1} s)");
        foreach (var line in clientLog) Log("  " + line);
        Log($"  Caller saw after {callSeconds:F2} s: {callerSaw}");
        Log($"  Server POSTs processed: {server.Posts}, orders created: {server.Orders.Count}, in flight after drain: {server.InFlight}");
        foreach (var p in log)
            Log($"  POST {p.Number} ({p.Protocol}) arrived at {p.ArrivedAtSeconds:F2} s: " +
                (p.NewOrder ? $"created {p.OrderId} at {p.CommittedAtSeconds:F2} s" : $"replayed {p.OrderId}") +
                $", returned {p.Status}, client had aborted: {p.ClientAborted}");

        Assert.Equal(0, server.InFlight);

        if (timings == Timings.Defaults && fault == Fault.Slow)
        {
            // The 30 s total timeout ends the call during the 3rd attempt, or during the 2nd delay if the jittered delays
            // add up to 10 s or more. Every attempt that started commits an order.
            Assert.InRange(server.Posts, 2, 3);
            Assert.Equal(server.Posts, server.Orders.Count);
        }
        else
        {
            var expectedPosts = (fault, retries, key) switch
            {
                (_, Retries.DisableForUnsafeHttpMethods, _) => 1,
                (Fault.Once503, _, _) => 2,
                (Fault.Slow, _, Key.CheckAtStartOnly or Key.CheckAtStartAndUniqueAtCommit) => 3,
                _ => 4,
            };
            Assert.Equal(expectedPosts, server.Posts);

            var expectedOrders = (fault, retries, key) switch
            {
                (_, _, Key.CheckAtStartAndUniqueAtCommit) => 1,
                (_, Retries.DisableForUnsafeHttpMethods, _) => 1,
                (Fault.Slow, _, Key.CheckAtStartOnly) => 2,
                (Fault.Once503, _, _) => 2,
                _ => 4,
            };
            Assert.Equal(expectedOrders, server.Orders.Count);
        }

        // What the caller saw.
        if (fault == Fault.Slow && key == Key.None)
        {
            var timeout = Assert.IsType<TimeoutRejectedException>(error);
            Assert.Contains(timings == Timings.Fast ? "'00:00:01'" : "'00:00:30'", timeout.Message);
            Assert.True(log.All(p => p.ClientAborted));
        }
        else
        {
            Assert.Null(error);
            var (expectedStatus, expectedBody) = (fault, retries, key) switch
            {
                (Fault.Slow, _, _) => (200, "order-1"),
                (Fault.Always503, Retries.DisableForUnsafeHttpMethods, _) => (503, "order-1"),
                (Fault.Once503, Retries.DisableForUnsafeHttpMethods, _) => (503, "order-1"),
                (Fault.Always503, _, Key.CheckAtStartAndUniqueAtCommit) => (503, "order-1"),
                (Fault.Once503, _, Key.CheckAtStartAndUniqueAtCommit) => (200, "order-1"),
                (Fault.Always503, _, _) => (503, "order-4"),
                (Fault.Always500, _, _) => (500, "order-4"),
                (Fault.Once503, _, _) => (201, "order-2"),
                _ => (0, ""),
            };
            Assert.Equal(expectedStatus, status);
            Assert.Equal(expectedBody, body);
        }
    }
}
