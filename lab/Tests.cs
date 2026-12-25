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
    string Name, int Seconds, string? Protocol, string Client, bool Obey,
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
            case "long":
                http.AddStandardResilienceHandler(options =>
                {
                    options.AttemptTimeout.Timeout = TimeSpan.FromSeconds(30);
                    options.TotalRequestTimeout.Timeout = TimeSpan.FromSeconds(90);
                    options.CircuitBreaker.SamplingDuration = TimeSpan.FromSeconds(60);
                });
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

/// <summary>Three checks next to the table: no version set, the handler's effective options, and a build without the NoWarn.</summary>
[Collection("lab")]
public sealed class Checks(LabFixture lab, ITestOutputHelper output)
{
    [Fact]
    public async Task No_protocol_version_set()
    {
        await Runner.RunAsync(lab, new Cell("c-no-version-plain-t2", 2, null, "plain", Obey: false, Calls: 3), output);
        await Runner.RunAsync(lab, new Cell("c-no-version-standard-t12", 12, null, "standard", Obey: false, Calls: 5), output);
    }

    [Fact]
    public void Effective_options_of_the_standard_handler()
    {
        var services = new ServiceCollection();
        services.AddHttpClient("mcp").AddStandardResilienceHandler();
        // Shows that "<client name>-standard" is the name the handler reads its options from.
        services.AddHttpClient("probe").AddStandardResilienceHandler(options => options.AttemptTimeout.Timeout = TimeSpan.FromSeconds(7));
        using var provider = services.BuildServiceProvider();
        var monitor = provider.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<HttpStandardResilienceOptions>>();
        var o = monitor.Get("mcp-standard");
        output.WriteLine($"OPTIONS|probe-standard|attempt-timeout={monitor.Get("probe-standard").AttemptTimeout.Timeout}");
        output.WriteLine(string.Join("|",
            "OPTIONS", "mcp-standard",
            $"attempt-timeout={o.AttemptTimeout.Timeout}",
            $"total-request-timeout={o.TotalRequestTimeout.Timeout}",
            $"retry-max-attempts={o.Retry.MaxRetryAttempts}",
            $"retry-delay={o.Retry.Delay}",
            $"retry-backoff={o.Retry.BackoffType}",
            $"retry-jitter={o.Retry.UseJitter}",
            $"retry-max-delay={o.Retry.MaxDelay?.ToString() ?? "(none)"}",
            $"retry-budget={(o.Retry.RetryBudget is null ? "(none)" : "set")}",
            $"breaker-sampling={o.CircuitBreaker.SamplingDuration}",
            $"breaker-failure-ratio={o.CircuitBreaker.FailureRatio}",
            $"breaker-minimum-throughput={o.CircuitBreaker.MinimumThroughput}",
            $"breaker-break-duration={o.CircuitBreaker.BreakDuration}"));
    }

    [Fact]
    public async Task Build_without_the_NoWarn()
    {
        var folder = Path.Combine(Path.GetTempPath(), "nowarn-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(folder);
        await File.WriteAllTextAsync(Path.Combine(folder, "Probe.csproj"), """
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net10.0</TargetFramework>
                <ImplicitUsings>enable</ImplicitUsings>
                <Nullable>enable</Nullable>
              </PropertyGroup>
              <ItemGroup>
                <PackageReference Include="Microsoft.Extensions.Http.Resilience" Version="11.1.0" />
              </ItemGroup>
            </Project>
            """);
        await File.WriteAllTextAsync(Path.Combine(folder, "Probe.cs"), """
            using Microsoft.Extensions.DependencyInjection;
            using Microsoft.Extensions.Http.Resilience;

            public static class Probe
            {
                public static void Unsafe(IServiceCollection services) =>
                    services.AddHttpClient("a").AddStandardResilienceHandler(options => options.Retry.DisableForUnsafeHttpMethods());

                public static void Post(IServiceCollection services) =>
                    services.AddHttpClient("b").AddStandardResilienceHandler(options => options.Retry.DisableFor(HttpMethod.Post));
            }
            """);

        var start = new System.Diagnostics.ProcessStartInfo("dotnet", "build --nologo -v n --no-incremental")
        {
            WorkingDirectory = folder,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        // The test host sets MSBuild variables that would confuse a second build.
        foreach (var key in start.Environment.Keys.Where(k => k.StartsWith("MSBUILD", StringComparison.OrdinalIgnoreCase)).ToList())
        {
            start.Environment.Remove(key);
        }

        using var process = System.Diagnostics.Process.Start(start)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        output.WriteLine($"NOWARN|exit-code={process.ExitCode}");
        foreach (var file in Directory.EnumerateFiles(folder, "*", SearchOption.AllDirectories).Where(f => f.EndsWith(".dll") || f.EndsWith(".cs") || f.EndsWith(".csproj")))
        {
            output.WriteLine($"NOWARN|file {file.Replace(folder, "<folder>")} {new FileInfo(file).Length} bytes");
        }

        foreach (var line in ((await stdout) + "\n" + (await stderr)).Split('\n').Select(l => l.Trim()).Where(l => l.Length > 0 && (l.Contains("error") || l.Contains("warn", StringComparison.OrdinalIgnoreCase) || l.Contains("Probe") || l.Contains("Build ") || l.Contains("csc") || l.Contains("Elapsed"))).Distinct().Take(60))
        {
            output.WriteLine($"NOWARN|{line.Replace(folder, "<folder>")}");
        }
    }
}

/// <summary>A longer time per attempt: the rules of the options, tools under the new limit and one over it.</summary>
[Collection("lab")]
public sealed class LongerTimeout(LabFixture lab, ITestOutputHelper output)
{
    [Theory]
    [InlineData(12, 20)]
    [InlineData(25, 20)]
    [InlineData(35, 10)]
    public async Task Cell(int seconds, int calls)
    {
        await Runner.RunAsync(lab, new Cell($"l-t{seconds}-new-long-ignore", seconds, Runner.New, "long", Obey: false, Calls: calls), output);
    }

    [Theory]
    [InlineData("attempt 30 s only", 30, 30, 30)]
    [InlineData("attempt 30 s, total 90 s", 30, 90, 30)]
    [InlineData("attempt 30 s, total 60 s, sampling 60 s", 30, 60, 60)]
    [InlineData("attempt 30 s, total 90 s, sampling 60 s", 30, 90, 60)]
    public void Rules_of_the_options(string name, int attempt, int total, int sampling)
    {
        var services = new ServiceCollection();
        services.AddHttpClient("mcp").AddStandardResilienceHandler(options =>
        {
            options.AttemptTimeout.Timeout = TimeSpan.FromSeconds(attempt);
            options.TotalRequestTimeout.Timeout = TimeSpan.FromSeconds(total);
            options.CircuitBreaker.SamplingDuration = TimeSpan.FromSeconds(sampling);
        });
        using var provider = services.BuildServiceProvider();
        string result;
        try
        {
            provider.GetRequiredService<Microsoft.Extensions.Options.IOptionsMonitor<HttpStandardResilienceOptions>>().Get("mcp-standard");
            provider.GetRequiredService<IHttpClientFactory>().CreateClient("mcp");
            result = "accepted";
        }
        catch (Exception e)
        {
            result = $"{e.GetType().Name}: {e.Message.ReplaceLineEndings(" ")}";
        }

        output.WriteLine($"RULES|{name}|{result}");
    }
}
