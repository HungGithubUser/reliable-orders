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

    public async Task InitializeAsync()
    {
        Stateless = await ServerHost.StartAsync("default", null, 5711);
    }

    public async Task DisposeAsync()
    {
        await Stateless.DisposeAsync();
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
        output.WriteLine($"SERVERS default={servers.Stateless.SessionMode}");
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
    [Trait("part", "old")]
    public async Task OlderSdk()
    {
        Versions();
        var s = servers.Stateless;
        await Sdk("o1-res-2026-15s", "res", "2026-07-28", s, 15000, 15000);
        await Sdk("o2-res-2025-15s", "res", "2025-11-25", s, 15000, 15000);
        await Sdk("o3-plain-2026-15s", "plain", "2026-07-28", s, 15000, 15000);
        await Sdk("o4-res-2026-12s-2s", "res", "2026-07-28", s, 12000, 2000);
    }
}
