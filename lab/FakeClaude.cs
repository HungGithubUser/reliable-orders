using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

namespace NoJson;

/// <summary>
/// The answer shapes. Field set and values follow the examples in the Claude API documentation
/// ("The stop_reason field" and "Refusal response"); only content, stop_reason and stop_details change.
/// </summary>
public static class Shapes
{
    public const string ValidText = "{\"customer\":\"Jan Smit\",\"quantity\":40,\"unitPrice\":12.5}";
    public const string CutText = "{\"customer\":\"Jan Smit\",\"quan";
    public const string ShortText = "{\"customer\":\"Jan Smit\"}";

    const string Empty = "[]";
    const string ThinkingOnly = "[{\"type\":\"thinking\",\"thinking\":\"\",\"signature\":\"EqQBCgIYAhIM\"}]";
    const string RefusalDetails =
        "{\"type\":\"refusal\",\"category\":\"cyber\",\"explanation\":\"This request was declined because it could enable cyber harm.\"}";

    /// <summary>Documented shapes first; "extra-short" is NOT a documented shape (see RESULT.md).</summary>
    public static readonly string[] Names =
    [
        "valid",
        "sef-empty",
        "sef-cut",
        "sef-thinking",
        "refusal",
        "max-cut",
        "max-empty",
        "extra-short",
    ];

    public static IEnumerable<object[]> All => Names.Select(n => new object[] { n });

    public static string Json(string name) =>
        name switch
        {
            "valid" => Message(Text(ValidText), "end_turn", "null", 50),
            "sef-empty" => Message(Empty, "schema_enforcement_failed", "null", 50),
            "sef-cut" => Message(Text(CutText), "schema_enforcement_failed", "null", 50),
            "sef-thinking" => Message(ThinkingOnly, "schema_enforcement_failed", "null", 50),
            "refusal" => Message(Empty, "refusal", RefusalDetails, 0),
            "max-cut" => Message(Text(CutText), "max_tokens", "null", 1024),
            "max-empty" => Message(Empty, "max_tokens", "null", 1024),
            "extra-short" => Message(Text(ShortText), "schema_enforcement_failed", "null", 50),
            _ => throw new ArgumentException(name),
        };

    static string Text(string text) =>
        "[{\"type\":\"text\",\"text\":" + JsonSerializer.Serialize(text) + "}]";

    static string Message(string content, string stopReason, string stopDetails, int outputTokens) =>
        "{\"id\":\"msg_01234\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-opus-5-6\","
        + "\"content\":" + content + ","
        + "\"stop_reason\":\"" + stopReason + "\",\"stop_sequence\":null,"
        + "\"stop_details\":" + stopDetails + ","
        + "\"usage\":{\"input_tokens\":412,\"output_tokens\":" + outputTokens + "}}";
}

/// <summary>
/// A small HTTP server on 127.0.0.1. It answers every POST with status 200 and the next shape of its
/// script (the last shape repeats), and keeps the request bodies.
/// </summary>
public sealed class FakeClaude : IDisposable
{
    readonly HttpListener _listener = new();
    readonly string[] _script;
    readonly List<string> _bodies = [];

    public string Url { get; }

    public FakeClaude(params string[] script)
    {
        _script = script;
        var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        Url = "http://127.0.0.1:" + port;
        _listener.Prefixes.Add(Url + "/");
        _listener.Start();
        _ = Task.Run(Loop);
    }

    public int Requests
    {
        get { lock (_bodies) return _bodies.Count; }
    }

    /// <summary>True when the last request asked for JSON by schema (output_config.format.type = json_schema).</summary>
    public bool SchemaSent
    {
        get
        {
            string? body;
            lock (_bodies) body = _bodies.LastOrDefault();
            if (body is null) return false;
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.TryGetProperty("output_config", out var config)
                && config.TryGetProperty("format", out var format)
                && format.TryGetProperty("type", out var type)
                && type.GetString() == "json_schema"
                && format.TryGetProperty("schema", out _);
        }
    }

    async Task Loop()
    {
        while (true)
        {
            HttpListenerContext context;
            try { context = await _listener.GetContextAsync(); }
            catch { return; }

            try
            {
                string body;
                using (var reader = new StreamReader(context.Request.InputStream, Encoding.UTF8))
                    body = await reader.ReadToEndAsync();

                int number;
                lock (_bodies)
                {
                    _bodies.Add(body);
                    number = _bodies.Count;
                }

                var shape = _script[Math.Min(number - 1, _script.Length - 1)];
                var bytes = Encoding.UTF8.GetBytes(Shapes.Json(shape));
                context.Response.StatusCode = 200;
                context.Response.ContentType = "application/json";
                context.Response.Headers["request-id"] = "req_fake";
                context.Response.ContentLength64 = bytes.Length;
                await context.Response.OutputStream.WriteAsync(bytes);
                context.Response.Close();
            }
            catch
            {
                // A broken connection must not stop the server.
            }
        }
    }

    public void Dispose()
    {
        try { _listener.Stop(); _listener.Close(); }
        catch { }
    }
}
