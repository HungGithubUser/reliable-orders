using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics;
using System.Text.Json;
using ModelContextProtocol.Server;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.WebHost.UseUrls("http://127.0.0.1:5102");
builder.Services.AddMcpServer().WithHttpTransport().WithTools<OrderTools>();
var app = builder.Build();
var clock = Stopwatch.StartNew();

app.MapGet("/stats", (string prefix) => Results.Json(Book.All.Where(p => p.Key.StartsWith(prefix)).ToDictionary(p => p.Key, p => p.Value.Snapshot())));
app.Use(async (ctx, next) =>
{
    string key = "-";
    Post? post = null;
    if (HttpMethods.IsPost(ctx.Request.Method))
    {
        ctx.Request.EnableBuffering();
        using var doc = await JsonDocument.ParseAsync(ctx.Request.Body);
        ctx.Request.Body.Position = 0;
        var root = doc.RootElement;
        if (root.TryGetProperty("params", out var p) && p.TryGetProperty("arguments", out var a) && a.TryGetProperty("orderKey", out var k))
        {
            key = k.GetString()!;
            post = new Post { id = root.GetProperty("id").GetRawText(), pv = ctx.Request.Headers["MCP-Protocol-Version"].ToString(), at = clock.ElapsedMilliseconds };
            Book.Of(key).Add(post);
        }
    }
    long start = clock.ElapsedMilliseconds;
    if (post is not null) ctx.Response.OnStarting(() => { post.firstByteMs = clock.ElapsedMilliseconds - start; return Task.CompletedTask; });
    try { await next(); }
    finally
    {
        if (post is not null)
        {
            post.closedEarly = ctx.RequestAborted.IsCancellationRequested;
            Console.WriteLine("CSSRV " + JsonSerializer.Serialize(new { key, post.id, post.pv, post.at, post.firstByteMs, endMs = clock.ElapsedMilliseconds - start, post.closedEarly }));
        }
    }
});
app.MapMcp("/mcp");
app.Run();

public sealed class Post
{
    public string id { get; set; } = "";
    public string pv { get; set; } = "";
    public long at { get; set; }
    public long firstByteMs { get; set; } = -1;
    public bool closedEarly { get; set; }
}

public sealed class Entry
{
    private readonly List<Post> _posts = [];
    public int Starts, Saves, Running, Cancelled, Signalled;
    public void Add(Post p) { lock (_posts) _posts.Add(p); }
    public object Snapshot() { lock (_posts) return new { starts = Starts, saves = Saves, running = Running, cancelled = Cancelled, signalled = Signalled, posts = _posts.ToArray() }; }
}

public static class Book
{
    public static readonly ConcurrentDictionary<string, Entry> All = new();
    public static Entry Of(string key) => All.GetOrAdd(key, _ => new Entry());
}

[McpServerToolType]
public sealed class OrderTools
{
    [McpServerTool(Name = "place_order"), Description("Saves one order after a slow step.")]
    public static async Task<string> PlaceOrder(string orderKey, int ms, string mode, CancellationToken cancellationToken)
    {
        var e = Book.Of(orderKey);
        int run = Interlocked.Increment(ref e.Starts);
        Interlocked.Increment(ref e.Running);
        using var reg = cancellationToken.Register(() => Interlocked.Increment(ref e.Signalled));
        try
        {
            await Task.Delay(ms, mode == "obey" ? cancellationToken : CancellationToken.None);
            Interlocked.Increment(ref e.Saves);
            return $"saved {orderKey} run {run}";
        }
        catch (OperationCanceledException) { Interlocked.Increment(ref e.Cancelled); throw; }
        finally { Interlocked.Decrement(ref e.Running); }
    }
}
