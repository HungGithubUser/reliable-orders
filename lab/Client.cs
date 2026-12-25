using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Options;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

namespace McpCheck;

// Innermost handler: it sees every HTTP try, also the ones a resilience handler repeats.
public sealed class WireLog(string cell) : DelegatingHandler
{
    private static int _seq;

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        int n = Interlocked.Increment(ref _seq);
        string id = "-", method = "-", key = "-";
        if (request.Content is not null)
        {
            try
            {
                await request.Content.LoadIntoBufferAsync();
                string text = await request.Content.ReadAsStringAsync(cancellationToken);
                using var doc = JsonDocument.Parse(text);
                (id, method, key) = Wire.Describe(doc.RootElement);
            }
            catch (Exception e)
            {
                method = "unreadable:" + e.GetType().Name;
            }
        }

        string version = request.Headers.TryGetValues("MCP-Protocol-Version", out var values) ? string.Join(",", values) : "-";
        var sw = Stopwatch.StartNew();
        Log.Add($"CLI {cell} #{n} send {request.Method} method={method} id={id} pv={version} key={key}");
        try
        {
            var response = await base.SendAsync(request, cancellationToken);
            Log.Add($"CLI {cell} #{n} headers method={method} id={id} key={key} status={(int)response.StatusCode} afterMs={sw.ElapsedMilliseconds} type={response.Content.Headers.ContentType?.MediaType}");
            return response;
        }
        catch (Exception e)
        {
            Log.Add($"CLI {cell} #{n} fail method={method} id={id} key={key} afterMs={sw.ElapsedMilliseconds} ex={e.GetType().Name}");
            throw;
        }
    }
}

public sealed record CallResult(string Key, string Outcome, long Ms, string Version);

public static class Clients
{
    // plain: new HttpClient, nothing added.
    // res: AddStandardResilienceHandler() with its defaults.
    // res-safe: the same, with Retry.DisableForUnsafeHttpMethods().
    public static HttpClient Make(string kind, string cell, out string settings)
    {
        if (kind == "plain")
        {
            settings = "new HttpClient (timeout 100 s default), no resilience";
            return new HttpClient(new WireLog(cell) { InnerHandler = new SocketsHttpHandler() });
        }

        var services = new ServiceCollection();
        var http = services.AddHttpClient("mcp");
        if (kind == "res")
        {
            http.AddStandardResilienceHandler();
        }
        else if (kind == "res-safe")
        {
            http.AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());
        }
        else
        {
            throw new ArgumentException(kind);
        }

        http.AddHttpMessageHandler(() => new WireLog(cell));
        var provider = services.BuildServiceProvider();
        var opts = provider.GetRequiredService<IOptionsMonitor<HttpStandardResilienceOptions>>().Get("mcp-standard");
        settings = $"standard resilience: attemptTimeout={opts.AttemptTimeout.Timeout.TotalSeconds}s totalTimeout={opts.TotalRequestTimeout.Timeout.TotalSeconds}s maxRetryAttempts={opts.Retry.MaxRetryAttempts} delay={opts.Retry.Delay.TotalSeconds}s backoff={opts.Retry.BackoffType} jitter={opts.Retry.UseJitter}";
        return provider.GetRequiredService<IHttpClientFactory>().CreateClient("mcp");
    }

    public static async Task<CallResult> CallOnce(HttpClient http, string url, string? pin, string key, int firstMs, int nextMs, string mode, bool askProgress)
    {
        var sw = Stopwatch.StartNew();
        string version = "-";
        try
        {
            var transport = new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri(url) }, http);
            McpClientOptions? options = pin is null ? null : new McpClientOptions { ProtocolVersion = pin };
            await using var client = await McpClient.CreateAsync(transport, options);
            version = client.NegotiatedProtocolVersion ?? "-";
            var arguments = new Dictionary<string, object?>
            {
                ["orderKey"] = key,
                ["firstMs"] = firstMs,
                ["nextMs"] = nextMs,
                ["mode"] = mode,
            };
            IProgress<ProgressNotificationValue>? progress = askProgress ? new Progress<ProgressNotificationValue>(_ => { }) : null;
            CallToolResult result = await client.CallToolAsync("place_order", arguments, progress);
            string text = string.Join(" ", result.Content.OfType<TextContentBlock>().Select(c => c.Text));
            return new CallResult(key, result.IsError == true ? "tool-error: " + Short(text) : "ok", sw.ElapsedMilliseconds, version);
        }
        catch (Exception e)
        {
            return new CallResult(key, "EX " + Chain(e), sw.ElapsedMilliseconds, version);
        }
    }

    public static string Chain(Exception e)
    {
        var names = new List<string>();
        for (Exception? x = e; x is not null && names.Count < 4; x = x.InnerException) names.Add(x.GetType().Name);
        return string.Join(" <- ", names) + " (" + Short(e.Message) + ")";
    }

    public static string Short(string text)
    {
        text = text.Replace('\r', ' ').Replace('\n', ' ');
        return text.Length <= 110 ? text : text[..110];
    }
}
