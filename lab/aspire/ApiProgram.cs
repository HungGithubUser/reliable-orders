// Replaces Program.cs of the ApiService project that the aspire-starter template made.
// The ServiceDefaults project is not touched. No retry or resilience line is written here.
using System.Diagnostics;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;

var builder = WebApplication.CreateBuilder(args);

// Add service defaults & Aspire client integrations.
builder.AddServiceDefaults();

// Add services to the container.
builder.Services.AddProblemDetails();
builder.Services.AddHttpClient("orders");

var app = builder.Build();

// Configure the HTTP request pipeline.
app.UseExceptionHandler();

string mcpUrl = app.Configuration["MCP_URL"] ?? throw new InvalidOperationException("MCP_URL is not set");

app.MapGet("/", () => "API service is running.");

app.MapPost("/orders/{key}", async (string key, int firstMs, int nextMs, string? pin, IHttpClientFactory factory) =>
{
    var sw = Stopwatch.StartNew();
    string version = "-";
    try
    {
        HttpClient http = factory.CreateClient("orders");
        var transport = new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri(mcpUrl) }, http);
        McpClientOptions? options = pin is null ? null : new McpClientOptions { ProtocolVersion = pin };
        await using var mcp = await McpClient.CreateAsync(transport, options);
        version = mcp.NegotiatedProtocolVersion ?? "-";
        var arguments = new Dictionary<string, object?>
        {
            ["orderKey"] = key,
            ["firstMs"] = firstMs,
            ["nextMs"] = nextMs,
            ["mode"] = "plain",
        };
        CallToolResult result = await mcp.CallToolAsync("place_order", arguments);
        return Results.Json(new { outcome = result.IsError == true ? "tool-error" : "ok", version, ms = sw.ElapsedMilliseconds });
    }
    catch (Exception e)
    {
        var names = new List<string>();
        for (Exception? x = e; x is not null && names.Count < 4; x = x.InnerException) names.Add(x.GetType().Name);
        return Results.Json(new { outcome = "EX " + string.Join(" <- ", names), version, ms = sw.ElapsedMilliseconds });
    }
});

app.MapDefaultEndpoints();

app.Run();
