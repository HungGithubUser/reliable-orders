using System.ClientModel;
using System.Collections.Concurrent;
using System.ComponentModel;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Agents.AI;
using Microsoft.Extensions.AI;
using OpenAI;
using OpenAI.Chat;

const string B = "http://127.0.0.1:5100";
int n = int.Parse(Environment.GetEnvironmentVariable("N")!);
var m = Environment.GetEnvironmentVariable("M");
var entries = new ConcurrentDictionary<string, int>();
var http = new HttpClient();

[Description("Saves an order.")]
async Task<string> SaveOrder(string @ref)
{
    entries.AddOrUpdate(@ref, 1, (_, x) => x + 1);
    var fault = @ref.Split('-')[1];
    using var req = new HttpRequestMessage(HttpMethod.Post, B + "/orders") { Content = JsonContent.Create(new Dictionary<string, string> { ["ref"] = @ref }) };
    if (fault is "throwkey" or "okk" or "lost1k" or "slow1k") req.Headers.Add("Idempotency-Key", @ref);
    using var res = await http.SendAsync(req);
    var j = (await res.Content.ReadFromJsonAsync<JsonObject>())!;
    if (fault is "throwall" or "throwkey" || (fault == "throw1" && (int)j["post"]! == 1)) throw new InvalidOperationException("could not write the receipt");
    return (string)j["result"]!;
}

async Task One(string r)
{
    string end; var t = System.Diagnostics.Stopwatch.StartNew();
    try
    {
        AIAgent agent = new OpenAIClient(new ApiKeyCredential("none"), new OpenAIClientOptions { Endpoint = new Uri(B + "/v1") })
            .GetChatClient("gpt-4.1").AsAIAgent(tools: [AIFunctionFactory.Create(SaveOrder, "save_order")]);
        end = "answer:" + (await agent.RunAsync($"Save the order ref={r}")).Text;
    }
    catch (Exception e) { end = "raised:" + e.GetType().Name; }
    var ms = t.ElapsedMilliseconds; await Task.Delay(2000);
    var s = (await http.GetFromJsonAsync<JsonObject>($"{B}/stats?ref={r}"))!;
    s["ref"] = r; s["entries"] = entries.GetValueOrDefault(r); s["end"] = end; s["ms"] = ms;
    Console.WriteLine("RUN|" + s.ToJsonString());
}

foreach (var f in Environment.GetEnvironmentVariable("FAULTS")!.Split(' '))
    await Task.WhenAll(new[] { "once", "again" }.SelectMany(p => Enumerable.Range(0, n).Select(i => One($"maf-{f}-{p}-m{m}-{i}"))));
