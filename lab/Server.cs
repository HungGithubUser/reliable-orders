using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.AspNetCore;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace McpCheck;

// One time line for the server, the tool and the client handler.
public static class Log
{
    private static readonly Stopwatch Clock = Stopwatch.StartNew();
    private static readonly ConcurrentQueue<string> Lines = new();

    public static void Add(string line) => Lines.Enqueue($"{Clock.ElapsedMilliseconds,8} {line}");

    public static List<string> Drain()
    {
        var list = new List<string>();
        while (Lines.TryDequeue(out var line)) list.Add(line);
        return list;
    }
}

public sealed record Post(string Method, string Id, string Version, long HeadersAtMs, long EndMs, bool Aborted, int Status);

// What the server saw for each order key.
public static class Orders
{
    private static readonly ConcurrentDictionary<string, int> StartedRuns = new();
    private static readonly ConcurrentDictionary<string, int> SavedRuns = new();
    private static readonly ConcurrentDictionary<string, int> CancelledRuns = new();
    private static readonly ConcurrentDictionary<string, ConcurrentQueue<Post>> PostsByKey = new();
    private static readonly ConcurrentDictionary<string, ConcurrentQueue<string>> ToolVersions = new();

    public static int Start(string key) => StartedRuns.AddOrUpdate(key, 1, (_, n) => n + 1);
    public static void Save(string key) => SavedRuns.AddOrUpdate(key, 1, (_, n) => n + 1);
    public static void Cancel(string key) => CancelledRuns.AddOrUpdate(key, 1, (_, n) => n + 1);
    public static void AddPost(string key, Post post) => PostsByKey.GetOrAdd(key, _ => new()).Enqueue(post);
    public static void AddToolVersion(string key, string version) => ToolVersions.GetOrAdd(key, _ => new()).Enqueue(version);

    public static int Started(string key) => StartedRuns.GetValueOrDefault(key);
    public static int Saved(string key) => SavedRuns.GetValueOrDefault(key);
    public static int Cancelled(string key) => CancelledRuns.GetValueOrDefault(key);
    public static List<Post> Posts(string key) => PostsByKey.TryGetValue(key, out var q) ? q.ToList() : new();
    public static List<string> VersionsSeenByTool(string key) => ToolVersions.TryGetValue(key, out var q) ? q.ToList() : new();
}

[McpServerToolType]
public sealed class OrderTools
{
    // mode: plain | progress | log | cancel-late | cancel-early
    [McpServerTool(Name = "place_order"), Description("Saves one order after a slow step.")]
    public static async Task<string> PlaceOrder(
        McpServer server,
        RequestContext<CallToolRequestParams> context,
        string orderKey,
        int firstMs,
        int nextMs,
        string mode,
        CancellationToken cancellationToken)
    {
        int run = Orders.Start(orderKey);
        int ms = run == 1 ? firstMs : nextMs;
        string id = context.JsonRpcRequest.Id.ToString();
        string version = context.JsonRpcRequest.Context?.ProtocolVersion ?? server.NegotiatedProtocolVersion ?? "-";
        Orders.AddToolVersion(orderKey, version);
        Log.Add($"TOOL start key={orderKey} run={run} id={id} pv={version} mode={mode} ms={ms}");

        if (mode == "progress")
        {
            if (context.Params?.ProgressToken is { } token)
            {
                await server.SendNotificationAsync("notifications/progress", new ProgressNotificationParams
                {
                    ProgressToken = token,
                    Progress = new ProgressNotificationValue { Progress = 0, Total = 1, Message = "started" },
                });
                Log.Add($"TOOL progress-sent key={orderKey} run={run}");
            }
            else
            {
                Log.Add($"TOOL no-progress-token key={orderKey} run={run}");
            }
        }

        if (mode == "log")
        {
            await server.SendNotificationAsync("notifications/message", new LoggingMessageNotificationParams
            {
                Level = LoggingLevel.Info,
                Data = JsonSerializer.SerializeToElement("started"),
            });
            Log.Add($"TOOL log-sent key={orderKey} run={run}");
        }

        if (mode == "cancel-early")
        {
            Orders.Save(orderKey);
            Log.Add($"TOOL saved-early key={orderKey} run={run} id={id}");
        }

        try
        {
            if (mode.StartsWith("cancel", StringComparison.Ordinal))
            {
                await Task.Delay(ms, cancellationToken);
            }
            else
            {
                await Task.Delay(ms);
            }
        }
        catch (OperationCanceledException)
        {
            Orders.Cancel(orderKey);
            Log.Add($"TOOL cancelled key={orderKey} run={run} id={id}");
            throw;
        }

        if (mode != "cancel-early")
        {
            Orders.Save(orderKey);
        }

        Log.Add($"TOOL end key={orderKey} run={run} id={id} saved=1 tokenCancelled={cancellationToken.IsCancellationRequested}");
        return $"saved {orderKey} run {run}";
    }
}

public sealed class ServerHost : IAsyncDisposable
{
    private readonly WebApplication _app;
    private static int _seq;

    public string Name { get; }
    public string Url { get; }
    public string SessionMode { get; private set; } = "?";

    private ServerHost(string name, string url, WebApplication app)
    {
        Name = name;
        Url = url;
        _app = app;
    }

    public static async Task<ServerHost> StartAsync(string name, HttpServerSessionMode? mode, int port)
    {
        string defaultMode = "?", usedMode = "?";
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls($"http://127.0.0.1:{port}");
        builder.Services.AddMcpServer()
            .WithHttpTransport(options =>
            {
                defaultMode = options.SessionMode.ToString();
                if (mode is { } m) options.SessionMode = m;
                usedMode = options.SessionMode.ToString();
            })
            .WithTools<OrderTools>();

        var app = builder.Build();

        app.Use(async (ctx, next) =>
        {
            int n = Interlocked.Increment(ref _seq);
            string id = "-", method = "-", key = "-";
            if (HttpMethods.IsPost(ctx.Request.Method))
            {
                try
                {
                    ctx.Request.EnableBuffering();
                    using var doc = await JsonDocument.ParseAsync(ctx.Request.Body);
                    ctx.Request.Body.Position = 0;
                    (id, method, key) = Wire.Describe(doc.RootElement);
                }
                catch (Exception e)
                {
                    method = "unreadable:" + e.GetType().Name;
                    if (ctx.Request.Body.CanSeek) ctx.Request.Body.Position = 0;
                }
            }

            string version = ctx.Request.Headers["MCP-Protocol-Version"].ToString();
            if (version.Length == 0) version = "-";
            var sw = Stopwatch.StartNew();
            long headersAt = -1;
            ctx.Response.OnStarting(() =>
            {
                headersAt = sw.ElapsedMilliseconds;
                return Task.CompletedTask;
            });
            Log.Add($"SRV {name} #{n} recv {ctx.Request.Method} method={method} id={id} pv={version} key={key}");
            try
            {
                await next();
            }
            finally
            {
                bool aborted = ctx.RequestAborted.IsCancellationRequested;
                Log.Add($"SRV {name} #{n} done method={method} id={id} key={key} status={ctx.Response.StatusCode} headersAtMs={headersAt} endMs={sw.ElapsedMilliseconds} aborted={aborted} type={ctx.Response.ContentType}");
                if (key != "-")
                {
                    Orders.AddPost(key, new Post(method, id, version, headersAt, sw.ElapsedMilliseconds, aborted, ctx.Response.StatusCode));
                }
            }
        });

        app.MapMcp("/mcp");
        await app.StartAsync();
        var host = new ServerHost(name, $"http://127.0.0.1:{port}/mcp", app);
        // The options callback runs when the options are first read; ask for them now.
        _ = app.Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<HttpServerTransportOptions>>().Value;
        host.SessionMode = $"{usedMode} (default {defaultMode})";
        return host;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await _app.StopAsync(cts.Token);
        }
        catch
        {
        }

        await _app.DisposeAsync();
    }
}

public static class Wire
{
    public static (string Id, string Method, string Key) Describe(JsonElement root)
    {
        string id = "-", method = "-", key = "-";
        if (root.ValueKind != JsonValueKind.Object) return (id, method, key);
        if (root.TryGetProperty("id", out var idEl)) id = idEl.GetRawText();
        if (root.TryGetProperty("method", out var mEl) && mEl.ValueKind == JsonValueKind.String) method = mEl.GetString()!;
        if (root.TryGetProperty("params", out var p) && p.ValueKind == JsonValueKind.Object &&
            p.TryGetProperty("arguments", out var a) && a.ValueKind == JsonValueKind.Object &&
            a.TryGetProperty("orderKey", out var k) && k.ValueKind == JsonValueKind.String)
        {
            key = k.GetString()!;
        }

        return (id, method, key);
    }
}
