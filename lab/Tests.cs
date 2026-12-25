using System.Collections.Concurrent;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using ModelContextProtocol;
using ModelContextProtocol.AspNetCore;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace McpRetry;

/// <summary>PostgreSQL in a container and two MCP servers, started once for all tests.</summary>
public sealed class LabFixture : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    WebApplication? _default;
    WebApplication? _stateful;

    /// <summary>Server with the SDK's default session mode.</summary>
    public Uri DefaultServer { get; private set; } = null!;

    /// <summary>Server with HttpServerSessionMode.Stateful, as older servers ran.</summary>
    public Uri StatefulServer { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        State.Db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using (var schema = State.Db.CreateCommand(Server.Schema))
        {
            await schema.ExecuteNonQueryAsync();
        }

        (_default, DefaultServer) = await Server.StartAsync(sessionMode: null);
        (_stateful, StatefulServer) = await Server.StartAsync(HttpServerSessionMode.Stateful);
    }

    public async Task DisposeAsync()
    {
        if (_default is not null) await _default.DisposeAsync();
        if (_stateful is not null) await _stateful.DisposeAsync();
        await State.Db.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

[CollectionDefinition("lab")]
public sealed class LabCollection : ICollectionFixture<LabFixture>;

/// <summary>Logs every attempt that really leaves the client, below the resilience handler.</summary>
public sealed class AttemptLog(ConcurrentQueue<(string CallId, long Ms, string Text)> attempts) : DelegatingHandler
{
    static readonly Regex CallIdPattern = new("\"callId\":\"([^\"]+)\"");

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var callId = "";
        if (request.Content is not null)
        {
            await request.Content.LoadIntoBufferAsync(cancellationToken);
            var match = CallIdPattern.Match(await request.Content.ReadAsStringAsync(cancellationToken));
            callId = match.Success ? match.Groups[1].Value : "";
        }

        var start = State.Clock.ElapsedMilliseconds;
        try
        {
            var response = await base.SendAsync(request, cancellationToken);
            attempts.Enqueue((callId, start, $"client attempt {request.Method} start={start}ms headers-received={State.Clock.ElapsedMilliseconds}ms status={(int)response.StatusCode}"));
            return response;
        }
        catch (Exception e)
        {
            attempts.Enqueue((callId, start, $"client attempt {request.Method} start={start}ms failed={State.Clock.ElapsedMilliseconds}ms {e.GetType().Name}"));
            throw;
        }
    }
}

public sealed record Cell(
    string Name, int Seconds, string Protocol, string Client, bool Obey,
    string Mode = "work-first", bool Key = false, bool Stateful = false, int Calls = 20, int AtOnce = 10);

public sealed record CallResult(int Index, string CallId, long Orders, int Posts, int RpcIds, string Told, long Ms);

public static class Runner
{
    public const string Old = "2025-11-25";
    public const string New = "2026-07-28";

    public static async Task<List<CallResult>> RunAsync(LabFixture lab, Cell cell, ITestOutputHelper output)
    {
        var attempts = new ConcurrentQueue<(string CallId, long Ms, string Text)>();
        var services = new ServiceCollection();
        var http = services.AddHttpClient("mcp");
        switch (cell.Client)
        {
            case "plain":
                break;
            case "standard":
                http.AddStandardResilienceHandler();
                break;
            case "safe":
                http.AddStandardResilienceHandler(options => options.Retry.DisableForUnsafeHttpMethods());
                break;
            default:
                throw new ArgumentException(cell.Client);
        }

        http.AddHttpMessageHandler(() => new AttemptLog(attempts));
        await using var provider = services.BuildServiceProvider();
        var httpClient = provider.GetRequiredService<IHttpClientFactory>().CreateClient("mcp");

        var transport = new HttpClientTransport(
            new HttpClientTransportOptions
            {
                Endpoint = cell.Stateful ? lab.StatefulServer : lab.DefaultServer,
                TransportMode = HttpTransportMode.StreamableHttp,
            },
            httpClient);

        var firstRequest = State.Requests.Count;
        var run = Guid.NewGuid().ToString("N")[..8];
        var results = new ConcurrentBag<CallResult>();
        string negotiated;

        await using (var client = await McpClient.CreateAsync(transport, new McpClientOptions { ProtocolVersion = cell.Protocol }))
        {
            negotiated = client.NegotiatedProtocolVersion ?? "(none)";
            using var gate = new SemaphoreSlim(cell.AtOnce);
            await Task.WhenAll(Enumerable.Range(0, cell.Calls).Select(async i =>
            {
                await gate.WaitAsync();
                try
                {
                    var callId = $"{cell.Name}-{run}-{i}";
                    var arguments = new Dictionary<string, object?>
                    {
                        ["callId"] = callId,
                        ["seconds"] = cell.Seconds,
                        ["obey"] = cell.Obey,
                        ["mode"] = cell.Mode,
                        ["operationKey"] = cell.Key ? Guid.NewGuid().ToString() : "",
                    };
                    var progress = cell.Mode == "progress-first" ? new Progress<ProgressNotificationValue>(_ => { }) : null;
                    var start = State.Clock.ElapsedMilliseconds;
                    string told;
                    try
                    {
                        var result = await client.CallToolAsync("place_order", arguments, progress);
                        var text = string.Join(" ", result.Content.OfType<TextContentBlock>().Select(block => block.Text));
                        told = result.IsError == true ? "tool error: " + Short(text) : "success";
                    }
                    catch (Exception e)
                    {
                        told = $"{e.GetType().Name}: {Short(e.Message)}" + (e.InnerException is { } inner ? $" (inner {inner.GetType().Name})" : "");
                    }

                    results.Add(new CallResult(i, callId, 0, 0, 0, told, State.Clock.ElapsedMilliseconds - start));
                }
                finally
                {
                    gate.Release();
                }
            }));
        }

        // A tool that ignores cancellation can still be at work after its caller gave up: wait for it before counting.
        var quietSince = State.Clock.ElapsedMilliseconds;
        var waitStart = quietSince;
        while (State.Clock.ElapsedMilliseconds - quietSince < 1500 && State.Clock.ElapsedMilliseconds - waitStart < 120_000)
        {
            if (Volatile.Read(ref State.Active) != 0)
            {
                quietSince = State.Clock.ElapsedMilliseconds;
            }

            await Task.Delay(100);
        }

        var requests = State.Requests.Skip(firstRequest).ToList();
        var final = new List<CallResult>();
        foreach (var call in results.OrderBy(r => r.Index))
        {
            await using var count = State.Db.CreateCommand("select count(*) from orders where call_id = $1");
            count.Parameters.AddWithValue(call.CallId);
            var orders = (long)(await count.ExecuteScalarAsync())!;
            var posts = requests.Where(r => r.CallId == call.CallId).ToList();
            final.Add(call with { Orders = orders, Posts = posts.Count, RpcIds = posts.Select(p => p.RpcId).Distinct().Count() });
        }

        var toolCalls = requests.Where(r => r.RpcMethod == "tools/call").ToList();
        var waits = toolCalls.Where(r => r.HeadersMs >= 0).Select(r => r.HeadersMs - r.StartMs).ToList();
        output.WriteLine(string.Join("|",
            "CELL", cell.Name,
            $"calls={final.Count}",
            $"client-negotiated={negotiated}",
            $"server-saw-version={Histogram(toolCalls.Select(r => r.ProtocolHeader.Length == 0 ? "(no header)" : r.ProtocolHeader))}",
            $"orders-per-call={Histogram(final.Select(r => r.Orders.ToString()))}",
            $"posts-per-call={Histogram(final.Select(r => r.Posts.ToString()))}",
            $"rpc-ids-per-call={Histogram(final.Select(r => r.RpcIds.ToString()))}",
            $"told={Histogram(final.Select(r => r.Told))}",
            $"call-ms={final.Min(r => r.Ms)}..{final.Max(r => r.Ms)}",
            $"server-ms-to-headers={(waits.Count == 0 ? "never" : $"{waits.Min()}..{waits.Max()}")}",
            $"aborted-posts={toolCalls.Count(r => r.Aborted)}",
            $"token-fired={State.ToolEvents.Count(e => e.CallId.StartsWith($"{cell.Name}-{run}-") && e.Text.Contains("token fired"))}"));

        foreach (var call in final)
        {
            output.WriteLine($"CALL|{cell.Name}|{call.Index}|orders={call.Orders}|posts={call.Posts}|rpc-ids={call.RpcIds}|told={call.Told}|ms={call.Ms}");
        }

        // Everything about the first call, and the requests of this cell that belong to no call (handshake).
        var first = final[0].CallId;
        var trace = requests.Where(r => r.CallId == first || r.CallId.Length == 0).Select(r => (Ms: r.StartMs, Text: r.ToString()))
            .Concat(State.ToolEvents.Where(e => e.CallId == first).Select(e => (e.Ms, Text: $"{e.Text} at={e.Ms}ms")))
            .Concat(attempts.Where(a => a.CallId == first || a.CallId.Length == 0).Select(a => (a.Ms, a.Text)))
            .OrderBy(line => line.Ms);
        foreach (var line in trace)
        {
            output.WriteLine($"TRACE|{cell.Name}|{line.Text}");
        }

        return final;
    }

    static string Short(string text)
    {
        var line = text.ReplaceLineEndings(" ").Replace('|', '/');
        return line.Length <= 110 ? line : line[..110];
    }

    static string Histogram(IEnumerable<string> values) =>
        string.Join("; ", values.GroupBy(v => v).OrderBy(g => g.Key, StringComparer.Ordinal).Select(g => $"{g.Key} x{g.Count()}"));
}

/// <summary>Step 1: the smallest cell, with its two controls.</summary>
[Collection("lab")]
public sealed class Smallest(LabFixture lab, ITestOutputHelper output)
{
    [Fact]
    public async Task Twelve_seconds_new_protocol_standard_handler()
    {
        await Runner.RunAsync(lab, new Cell("s-t12-new-standard-ignore", 12, Runner.New, "standard", Obey: false, Calls: 5), output);
        await Runner.RunAsync(lab, new Cell("s-t12-old-standard-ignore", 12, Runner.Old, "standard", Obey: false, Calls: 3), output);
        var plain = await Runner.RunAsync(lab, new Cell("s-t12-new-plain-ignore", 12, Runner.New, "plain", Obey: false, Calls: 3), output);
        Assert.All(plain, call => Assert.Equal(1L, call.Orders));
    }
}

/// <summary>Step 2: the table. Only the plain client has an expected result; the other cells are measurements.</summary>
[Collection("lab")]
public sealed class Table(LabFixture lab, ITestOutputHelper output)
{
    public static IEnumerable<object[]> Cells() =>
        from seconds in new[] { 2, 12, 25 }
        from protocol in new[] { "old", "new" }
        from client in new[] { "plain", "standard", "safe" }
        from cancel in new[] { "obey", "ignore" }
        select new object[] { seconds, protocol, client, cancel };

    [Theory]
    [MemberData(nameof(Cells))]
    public async Task Cell(int seconds, string protocol, string client, string cancel)
    {
        var cell = new Cell($"t{seconds}-{protocol}-{client}-{cancel}", seconds, protocol == "old" ? Runner.Old : Runner.New, client, Obey: cancel == "obey");
        var calls = await Runner.RunAsync(lab, cell, output);
        if (client == "plain")
        {
            Assert.All(calls, call => Assert.Equal(1L, call.Orders));
            Assert.All(calls, call => Assert.Equal("success", call.Told));
        }
    }
}

/// <summary>Step 3: each repair alone, next to the same cell without a repair.</summary>
[Collection("lab")]
public sealed class Repair(LabFixture lab, ITestOutputHelper output)
{
    [Theory]
    [InlineData(12, "work-first")]
    [InlineData(25, "work-first")]
    [InlineData(12, "first-slow")]
    public async Task Operation_key_alone(int seconds, string mode)
    {
        await Runner.RunAsync(lab, new Cell($"r-key-t{seconds}-{mode}", seconds, Runner.New, "standard", Obey: false, Mode: mode, Key: true), output);
    }

    [Fact]
    public async Task Retries_off_for_post_alone_first_slow()
    {
        await Runner.RunAsync(lab, new Cell("r-safe-t12-first-slow", 12, Runner.New, "safe", Obey: false, Mode: "first-slow"), output);
    }
}

/// <summary>Cells outside the table that explain it.</summary>
[Collection("lab")]
public sealed class Extras(LabFixture lab, ITestOutputHelper output)
{
    [Theory]
    // The first execution takes 12 s, the next ones 2 s: can the caller get "success" and two orders?
    [InlineData("x-first-slow-new-standard", "new", "standard", "first-slow", false, false, 12)]
    [InlineData("x-first-slow-old-standard", "old", "standard", "first-slow", false, false, 12)]
    [InlineData("x-first-slow-new-plain", "new", "plain", "first-slow", false, false, 12)]
    // The tool saves first and then works for 12 s, and it obeys cancellation.
    [InlineData("x-insert-first-new-standard-obey", "new", "standard", "insert-first", true, false, 12)]
    // The tool reports progress before it works.
    [InlineData("x-progress-first-new-standard", "new", "standard", "progress-first", false, false, 12)]
    // Old protocol against a server in stateful mode.
    [InlineData("x-stateful-old-standard", "old", "standard", "work-first", false, true, 12)]
    [InlineData("x-stateful-old-plain", "old", "plain", "work-first", false, true, 12)]
    // Just under and just over the 10 s of one attempt.
    [InlineData("x-t9-new-standard", "new", "standard", "work-first", false, false, 9)]
    [InlineData("x-t11-new-standard", "new", "standard", "work-first", false, false, 11)]
    public async Task Cell(string name, string protocol, string client, string mode, bool obey, bool stateful, int seconds)
    {
        await Runner.RunAsync(lab, new Cell(name, seconds, protocol == "old" ? Runner.Old : Runner.New, client, obey, mode, Stateful: stateful), output);
    }
}
