using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using ModelContextProtocol.AspNetCore;
using ModelContextProtocol.Client;
using Microsoft.Extensions.Http.Resilience;
using Xunit;
using Xunit.Abstractions;

namespace McpCheck;

public sealed class Servers : IAsyncLifetime
{
    public ServerHost Stateless = null!;
    public ServerHost Stateful = null!;
    public ServerHost Hybrid = null!;

    public async Task InitializeAsync()
    {
        Stateless = await ServerHost.StartAsync("default", null, 5711);
        Stateful = await ServerHost.StartAsync("stateful", HttpServerSessionMode.Stateful, 5712);
        Hybrid = await ServerHost.StartAsync("hybrid", HttpServerSessionMode.StatefulForInitializeClients, 5713);
    }

    public async Task DisposeAsync()
    {
        await Stateless.DisposeAsync();
        await Stateful.DisposeAsync();
        await Hybrid.DisposeAsync();
    }
}

public sealed class Cells(Servers servers, ITestOutputHelper output) : IClassFixture<Servers>
{
    private const int Calls = 20;
    private const int Batch = 10;

    private void Versions()
    {
        static string V(Type t) => t.Assembly.GetName().Name + " " +
            (t.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? t.Assembly.GetName().Version?.ToString());
        output.WriteLine($"VERSIONS runtime={Environment.Version} os={Environment.OSVersion}");
        output.WriteLine("VERSIONS " + V(typeof(McpClient)));
        output.WriteLine("VERSIONS " + V(typeof(HttpServerTransportOptions)));
        output.WriteLine("VERSIONS " + V(typeof(HttpStandardResilienceOptions)));
        output.WriteLine("VERSIONS " + V(typeof(Polly.ResiliencePipeline)));
        output.WriteLine($"SERVERS default={servers.Stateless.SessionMode} stateful={servers.Stateful.SessionMode} hybrid={servers.Hybrid.SessionMode}");
    }

    private static string Hist<T>(IEnumerable<T> values) =>
        string.Join(", ", values.GroupBy(v => v?.ToString() ?? "-").OrderByDescending(g => g.Count()).Select(g => $"[{g.Key}] x{g.Count()}"));

    private static string Spread(IEnumerable<long> values)
    {
        var list = values.OrderBy(v => v).ToList();
        return list.Count == 0 ? "none" : $"min {list[0]} median {list[list.Count / 2]} max {list[^1]} (n={list.Count})";
    }

    private async Task RunCell(string cell, string about, Func<string, Task<CallResult>> call)
    {
        var results = new List<CallResult>();
        for (int start = 0; start < Calls; start += Batch)
        {
            var batch = Enumerable.Range(start, Math.Min(Batch, Calls - start)).Select(i => call($"{cell}-{i:00}"));
            results.AddRange(await Task.WhenAll(batch));
        }

        // Wait until every tool run that started has ended (saved or cancelled), at most 25 s.
        var wait = Stopwatch.StartNew();
        while (wait.ElapsedMilliseconds < 25000 &&
               results.Any(r => Orders.Started(r.Key) != Orders.Saved(r.Key) + Orders.Cancelled(r.Key)))
        {
            await Task.Delay(250);
        }

        await Task.Delay(500);
        var toolPosts = results.ToDictionary(r => r.Key, r => Orders.Posts(r.Key).Where(p => p.Method == "tools/call").ToList());
        output.WriteLine($"CELL {cell} | {about} | calls={results.Count}");
        output.WriteLine($"  RESULT {cell} caller outcome: {Hist(results.Select(r => r.Outcome))}");
        output.WriteLine($"  RESULT {cell} caller ms: {Spread(results.Select(r => r.Ms))}");
        output.WriteLine($"  RESULT {cell} version agreed (client side): {Hist(results.Select(r => r.Version))}");
        output.WriteLine($"  RESULT {cell} version on the POST header (server side): {Hist(toolPosts.Values.SelectMany(p => p).Select(p => p.Version))}");
        output.WriteLine($"  RESULT {cell} version seen by the tool: {Hist(results.SelectMany(r => Orders.VersionsSeenByTool(r.Key)))}");
        output.WriteLine($"  RESULT {cell} tools/call POSTs per call: {Hist(toolPosts.Values.Select(p => p.Count))}");
        output.WriteLine($"  RESULT {cell} distinct JSON-RPC ids per call: {Hist(toolPosts.Values.Select(p => p.Select(x => x.Id).Distinct().Count()))}");
        output.WriteLine($"  RESULT {cell} tool runs started per call: {Hist(results.Select(r => Orders.Started(r.Key)))}");
        output.WriteLine($"  RESULT {cell} tool runs cancelled per call: {Hist(results.Select(r => Orders.Cancelled(r.Key)))}");
        output.WriteLine($"  RESULT {cell} orders saved per call: {Hist(results.Select(r => Orders.Saved(r.Key)))}");
        output.WriteLine($"  RESULT {cell} orders saved in all: {results.Sum(r => Orders.Saved(r.Key))} for {results.Count} calls");
        output.WriteLine($"  RESULT {cell} server ms until response headers (tools/call; -1 = never started): {Spread(toolPosts.Values.SelectMany(p => p).Select(p => p.HeadersAtMs))}");
        output.WriteLine($"  RESULT {cell} server ms until end of POST (tools/call): {Spread(toolPosts.Values.SelectMany(p => p).Select(p => p.EndMs))}");
        output.WriteLine($"  RESULT {cell} POSTs whose connection the client dropped: {toolPosts.Values.SelectMany(p => p).Count(p => p.Aborted)} of {toolPosts.Values.Sum(p => p.Count)}");
        foreach (var r in results)
        {
            output.WriteLine($"  CALL {r.Key} outcome={r.Outcome} ms={r.Ms} version={r.Version} posts={toolPosts[r.Key].Count} ids={string.Join("/", toolPosts[r.Key].Select(p => p.Id))} started={Orders.Started(r.Key)} saved={Orders.Saved(r.Key)} cancelled={Orders.Cancelled(r.Key)}");
        }

        foreach (var line in Log.Drain()) output.WriteLine("  LOG " + line);
        Assert.Equal(Calls, results.Count);
    }

    private Task Sdk(string cell, string kind, string? pin, ServerHost server, int firstMs, int nextMs, string mode = "plain", bool askProgress = false)
    {
        HttpClient http = Clients.Make(kind, cell, out string settings);
        string about = $"client={kind} ({settings}) pin={pin ?? "none"} server={server.Name}/{server.SessionMode} tool first={firstMs}ms next={nextMs}ms mode={mode} askProgress={askProgress}";
        return RunCell(cell, about, key => Clients.CallOnce(http, server.Url, pin, key, firstMs, nextMs, mode, askProgress));
    }

    [Fact]
    [Trait("part", "core")]
    public async Task Part1_Claim()
    {
        Versions();
        var s = servers.Stateless;
        await Sdk("c1-res-2026-15s", "res", "2026-07-28", s, 15000, 15000);
        await Sdk("c2-res-2025-15s", "res", "2025-11-25", s, 15000, 15000);
        await Sdk("c3-plain-2026-15s", "plain", "2026-07-28", s, 15000, 15000);
        await Sdk("c4-plain-2025-15s", "plain", "2025-11-25", s, 15000, 15000);
        await Sdk("c5-res-2026-12s-2s", "res", "2026-07-28", s, 12000, 2000);
        await Sdk("c6-res-2025-12s-2s", "res", "2025-11-25", s, 12000, 2000);
        await Sdk("c7-plain-2026-12s-2s", "plain", "2026-07-28", s, 12000, 2000);
        await Sdk("c8-plain-2025-12s-2s", "plain", "2025-11-25", s, 12000, 2000);
        await Sdk("c9-res-auto-15s", "res", null, s, 15000, 15000);
    }

    [Fact]
    [Trait("part", "core")]
    public async Task Part3_Attack()
    {
        Versions();
        var s = servers.Stateless;
        await Sdk("a1-res-2026-8s", "res", "2026-07-28", s, 8000, 8000);
        await Sdk("a2-res-2026-progress", "res", "2026-07-28", s, 15000, 15000, "progress", askProgress: true);
        await Sdk("a3-res-2026-progress-not-asked", "res", "2026-07-28", s, 15000, 15000, "progress", askProgress: false);
        await Sdk("a4-res-2026-log-event", "res", "2026-07-28", s, 15000, 15000, "log");
        await Sdk("a5-res-2026-cancel-late", "res", "2026-07-28", s, 15000, 15000, "cancel-late");
        await Sdk("a6-res-2026-cancel-early", "res", "2026-07-28", s, 15000, 15000, "cancel-early");
        await Sdk("a7-res-auto-stateful", "res", null, servers.Stateful, 15000, 15000);
        await Sdk("a8-res-auto-hybrid", "res", null, servers.Hybrid, 15000, 15000);
        await Sdk("a9-res-safe-2026-15s", "res-safe", "2026-07-28", s, 15000, 15000);
        await Sdk("a10-plain-auto-15s", "plain", null, s, 15000, 15000);
    }

    [Fact]
    [Trait("part", "aspire")]
    public async Task Part2_AspireTemplate()
    {
        Versions();
        string work = Path.Combine(Path.GetTempPath(), "aspire-check-" + Guid.NewGuid().ToString("N")[..8]);
        string src = Path.Combine(AppContext.BaseDirectory, "aspire");
        var (code, text) = await Run("bash", [Path.Combine(src, "make.sh"), work, src], null, TimeSpan.FromMinutes(12));
        foreach (var line in text.Split('\n')) output.WriteLine("MAKE " + line.TrimEnd());
        Assert.Equal(0, code);
        string dll = text.Split('\n').Last(l => l.StartsWith("BUILT ", StringComparison.Ordinal))[6..].Trim();
        Assert.True(File.Exists(dll), "service not built: " + dll);

        const string apiUrl = "http://127.0.0.1:5720";
        var info = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = Path.Combine(work, "Shop", "Shop.ApiService"),
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        info.ArgumentList.Add(dll);
        info.Environment["ASPNETCORE_URLS"] = apiUrl;
        info.Environment["MCP_URL"] = servers.Stateless.Url;
        using var api = Process.Start(info)!;
        var apiLog = new List<string>();
        api.OutputDataReceived += (_, e) => { if (e.Data is not null) lock (apiLog) apiLog.Add(e.Data); };
        api.ErrorDataReceived += (_, e) => { if (e.Data is not null) lock (apiLog) apiLog.Add(e.Data); };
        api.BeginOutputReadLine();
        api.BeginErrorReadLine();
        try
        {
            using var caller = new HttpClient { Timeout = TimeSpan.FromMinutes(3) };
            bool up = false;
            for (int i = 0; i < 120 && !up && !api.HasExited; i++)
            {
                try
                {
                    using var r = await caller.GetAsync(apiUrl + "/");
                    up = r.IsSuccessStatusCode;
                }
                catch (HttpRequestException)
                {
                    await Task.Delay(500);
                }
            }

            Assert.True(up, "the service did not start");

            async Task<CallResult> Call(string key, int firstMs, int nextMs, string? pin)
            {
                var sw = Stopwatch.StartNew();
                try
                {
                    string url = $"{apiUrl}/orders/{key}?firstMs={firstMs}&nextMs={nextMs}" + (pin is null ? "" : "&pin=" + pin);
                    using var response = await caller.PostAsync(url, null);
                    string body = await response.Content.ReadAsStringAsync();
                    using var doc = JsonDocument.Parse(body);
                    return new CallResult(key, doc.RootElement.GetProperty("outcome").GetString() ?? "-",
                        doc.RootElement.GetProperty("ms").GetInt64(), doc.RootElement.GetProperty("version").GetString() ?? "-");
                }
                catch (Exception e)
                {
                    return new CallResult(key, "CALLER-EX " + Clients.Chain(e), sw.ElapsedMilliseconds, "-");
                }
            }

            const string about = "client=HttpClient from IHttpClientFactory in a service made from aspire-starter, ServiceDefaults unchanged; server=default";
            await RunCell("s1-aspire-auto-15s", about + " pin=none tool 15s/15s", k => Call(k, 15000, 15000, null));
            await RunCell("s2-aspire-2025-15s", about + " pin=2025-11-25 tool 15s/15s", k => Call(k, 15000, 15000, "2025-11-25"));
            await RunCell("s3-aspire-auto-12s-2s", about + " pin=none tool 12s/2s", k => Call(k, 12000, 2000, null));
            await RunCell("s4-aspire-auto-8s", about + " pin=none tool 8s/8s", k => Call(k, 8000, 8000, null));
        }
        finally
        {
            if (!api.HasExited) api.Kill(entireProcessTree: true);
            lock (apiLog)
            {
                foreach (var line in apiLog.Take(200)) output.WriteLine("API " + line);
            }
        }
    }

    private static async Task<(int Code, string Text)> Run(string file, string[] args, string? dir, TimeSpan limit)
    {
        var info = new ProcessStartInfo(file)
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        if (dir is not null) info.WorkingDirectory = dir;
        foreach (var a in args) info.ArgumentList.Add(a);
        using var p = Process.Start(info)!;
        var lines = new List<string>();
        p.OutputDataReceived += (_, e) => { if (e.Data is not null) lock (lines) lines.Add(e.Data); };
        p.ErrorDataReceived += (_, e) => { if (e.Data is not null) lock (lines) lines.Add(e.Data); };
        p.BeginOutputReadLine();
        p.BeginErrorReadLine();
        using var cts = new CancellationTokenSource(limit);
        try
        {
            await p.WaitForExitAsync(cts.Token);
        }
        catch (OperationCanceledException)
        {
            p.Kill(entireProcessTree: true);
            lock (lines) lines.Add("TIMEOUT");
            return (-1, string.Join('\n', lines));
        }

        p.WaitForExit();
        lock (lines) return (p.ExitCode, string.Join('\n', lines));
    }
}
