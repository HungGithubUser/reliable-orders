using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Client;

var (url, prefix, ms, pin, kind, calls) = (args[0], args[1], int.Parse(args[2]), args[3], args[4], int.Parse(args[5]));
HttpClient http;
if (kind == "plain") http = new HttpClient();
else
{
    var services = new ServiceCollection();
    services.AddHttpClient("mcp").AddStandardResilienceHandler();
    http = services.BuildServiceProvider().GetRequiredService<IHttpClientFactory>().CreateClient("mcp");
}

var transport = new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri(url) }, http);
await using var client = await McpClient.CreateAsync(transport, new McpClientOptions { ProtocolVersion = pin });
await Task.WhenAll(Enumerable.Range(0, calls).Select(async i =>
{
    var key = prefix + i;
    var sw = Stopwatch.StartNew();
    string told;
    try
    {
        var r = await client.CallToolAsync("place_order", new Dictionary<string, object?> { ["orderKey"] = key, ["ms"] = ms, ["mode"] = "ignore" });
        told = r.IsError == true ? "tool error" : "success";
    }
    catch (Exception e) { told = $"exception {e.GetType().Name}: {e.Message}"; }
    Console.WriteLine(JsonSerializer.Serialize(new { key, told, ms = sw.ElapsedMilliseconds, agreed = client.NegotiatedProtocolVersion }));
}));
