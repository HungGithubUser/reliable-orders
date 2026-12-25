using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;
using Xunit.Abstractions;

public record Call(string Method, string Path, string? Body = null, int TimeoutMs = 10000);
public record Got(string Outcome, int Status, string[] Headers, string Body, long Ms)
{
    public string Text => Encoding.UTF8.GetString(Convert.FromBase64String(Body));
}

/// Small .NET client: plain HttpClient, no retries.
public static class DotnetClient
{
    public static async Task<Got[]> Run(string baseUrl, bool parallel, Call[] calls)
    {
        using var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false }) { Timeout = Timeout.InfiniteTimeSpan };
        if (parallel) return await Task.WhenAll(calls.Select(c => One(http, baseUrl, c)));
        var got = new List<Got>();
        foreach (var c in calls) got.Add(await One(http, baseUrl, c));
        return got.ToArray();
    }

    static async Task<Got> One(HttpClient http, string baseUrl, Call c)
    {
        var clock = Stopwatch.StartNew();
        var status = 0; var headers = Array.Empty<string>();
        Got End(string outcome, byte[]? body = null) => new(outcome, status, headers, Convert.ToBase64String(body ?? []), clock.ElapsedMilliseconds);
        using var stop = new CancellationTokenSource(c.TimeoutMs);
        try
        {
            using var request = new HttpRequestMessage(new HttpMethod(c.Method), baseUrl + c.Path);
            request.Headers.Add("Idempotency-Key", "k-1");
            if (c.Body != null) request.Content = new StringContent(c.Body, new MediaTypeHeaderValue("application/json"));
            using var answer = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, stop.Token);
            status = (int)answer.StatusCode;
            headers = answer.Headers.Concat(answer.Content.Headers).SelectMany(h => h.Value.Select(v => $"{h.Key}: {v}")).Append("reason: " + answer.ReasonPhrase).ToArray();
            return End("answer", await answer.Content.ReadAsByteArrayAsync(stop.Token));
        }
        catch (OperationCanceledException) { return End("timeout"); }
        catch (Exception e) when (e is HttpRequestException or IOException) { return End(status == 0 ? "no answer" : "cut"); }
    }
}

public class Tests(ITestOutputHelper output)
{
    const string Tool = "http://localhost:8090", Target = "http://localhost:9000";
    static readonly string Dir = Path.Combine(Root(), "tool");
    static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);
    static readonly HttpClient Http = new();
    static readonly SemaphoreSlim Once = new(1, 1);
    static bool targetUp;

    static string Root()
    {
        var d = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(d!.FullName, "Lab.csproj"))) d = d.Parent;
        return d.FullName;
    }

    static (int Code, string Out) Sh(string command)
    {
        var p = Process.Start(new ProcessStartInfo("bash", ["-c", command]) { WorkingDirectory = Dir, RedirectStandardOutput = true, RedirectStandardError = true })!;
        var err = p.StandardError.ReadToEndAsync();
        var text = p.StandardOutput.ReadToEnd(); p.WaitForExit();
        return (p.ExitCode, text + err.Result);
    }

    static async Task Until(Func<Task<bool>> ok, string what)
    {
        for (var i = 0; i < 150; i++) { try { if (await ok()) return; } catch (HttpRequestException) { } await Task.Delay(200); }
        throw new Exception("waited 30 s for: " + what);
    }

    static async Task Prepare()
    {
        await Once.WaitAsync();
        try
        {
            if (targetUp) return;
            var made = Process.Start(new ProcessStartInfo("bash", ["unpack.sh"]) { WorkingDirectory = Root() })!; made.WaitForExit();
            Assert.Equal(0, made.ExitCode);
            Process.Start(new ProcessStartInfo("node", ["tool/test/target.mjs"]) { WorkingDirectory = Root() });
            await Until(async () => (await Http.GetAsync(Target + "/hits")).IsSuccessStatusCode, "target");
            targetUp = true;
        }
        finally { Once.Release(); }
    }

    static async Task<JsonArray> Hits() => JsonNode.Parse(await Http.GetStringAsync(Target + "/hits"))!.AsArray();

    static async Task StartTool(bool between, string rules)
    {
        File.WriteAllText(Path.Combine(Dir, "rules.json"), $$"""{ "target": "{{(between ? "http://host.docker.internal:9000" : "")}}", "rules": [{{rules}}] }""");
        Sh("docker compose down; sudo rm -rf log");
        var up = Sh("docker compose up -d");
        Assert.True(up.Code == 0, up.Out);
        await Until(() => Task.FromResult(Sh("docker compose logs").Out.Contains("Ready on")), "tool");
        await Hits();
    }

    static async Task<Got[]> Client(string client, string baseUrl, bool parallel, Call[] calls)
    {
        if (client == "dotnet") return await DotnetClient.Run(baseUrl, parallel, calls);
        var p = Process.Start(new ProcessStartInfo("node", ["test/client.mjs", JsonSerializer.Serialize(new { @base = baseUrl, parallel, calls }, Web)]) { WorkingDirectory = Dir, RedirectStandardOutput = true })!;
        var text = await p.StandardOutput.ReadToEndAsync(); await p.WaitForExitAsync();
        return JsonSerializer.Deserialize<Got[]>(text, Web)!;
    }

    static JsonNode[] Log()
    {
        var file = Directory.GetFiles(Path.Combine(Dir, "log")).Single();
        return File.ReadAllLines(file).Skip(1).Select(l => JsonNode.Parse(l)!).OrderBy(l => (int)l["nr"]!).ToArray();
    }

    const string Order = """{"product":"P-10","quantity":2}""";
    static readonly Call Post = new("POST", "/orders", Order), Get = new("GET", "/orders/A-1"), Delete = new("DELETE", "/orders/A-1");

    // want, per call: what the client got | what the tool's log says the caller got | times the other system handled it | text in the client's answer
    record Case(string Rules, Call[] Calls, (string Client, string Log, int Handled, string Text)[] Want, bool Parallel = false, bool OnlyBetween = false, int MinMs = 0);

    static readonly Dictionary<string, Case> Cases = new()
    {
        ["no-rule"] = new("", [Post, Get, Delete], [("answer 201", "status 201", 1, "\"orderId\":\"A-1\""), ("answer 200", "status 200", 1, "\"quantity\":2"), ("answer 200", "status 200", 1, "true")]),
        ["ten-at-once"] = new("", Enumerable.Repeat(Post, 10).ToArray(), Enumerable.Repeat(("answer 201", "status 201", 1, "P-10"), 10).ToArray(), Parallel: true),
        ["lost-first"] = new("""{"on":"POST /orders","call":1,"fail":"lost"}""", [Post, Post], [("no answer 0", "nothing: connection closed", 1, ""), ("answer 201", "status 201", 1, "\"orderId\":\"A-2\"")]),
        ["lost-on-open-connection"] = new("""{"on":"POST /orders","call":2,"fail":"lost"}""", [Post, Post, Post], [("answer 201", "status 201", 1, "A-1"), ("no answer 0", "nothing: connection closed", 1, ""), ("answer 201", "status 201", 1, "A-3")]),
        ["slow-impatient"] = new("""{"on":"POST /orders","call":1,"fail":"slow","seconds":4}""", [Post with { TimeoutMs = 1000 }, Post], [("timeout 0", "nothing: it left after", 1, ""), ("answer 201", "status 201", 1, "A-2")]),
        ["slow-patient"] = new("""{"on":"POST /orders","fail":"slow","seconds":2}""", [Post], [("answer 201", "status 201", 1, "A-1")], MinMs: 1950),
        ["cut"] = new("""{"on":"POST /orders","call":1,"fail":"cut"}""", [Post, Post], [("cut 201", "status 201 and ", 1, ""), ("answer 201", "status 201", 1, "A-2")]),
        ["error500"] = new("""{"on":"POST /orders","call":1,"fail":"error500"}""", [Post, Post], [("answer 500", "status 500", 1, "Internal Server Error"), ("answer 201", "status 201", 1, "A-2")]),
        ["error-in-ok"] = new("""{"on":"POST /orders","call":1,"fail":"errorInOk","body":{"ok":false,"message":"Product blocked"}}""", [Post, Post], [("answer 200", "status 200", 0, "Product blocked"), ("answer 201", "status 201", 1, "A-1")]),
        ["twice"] = new("""{"on":"POST /orders","call":1,"fail":"twice"}""", [Post, Post], [("answer 201", "status 201", 2, "A-2"), ("answer 201", "status 201", 1, "A-3")]),
        ["next-call-fails"] = new("""{"on":"POST /orders","after":"DELETE /orders/*","call":1,"fail":"refuse"}""", [Post, Delete, Post, Post], [("answer 201", "status 201", 1, "A-1"), ("answer 200", "status 200", 1, "true"), ("answer 409", "status 409", 0, "Refused"), ("answer 201", "status 201", 1, "A-2")]),
        ["wrong"] = new("""{"on":"GET /orders/*","call":1,"fail":"wrong","set":{"quantity":20}}""", [Get, Get], [("answer 200", "status 200", 1, "\"quantity\":20"), ("answer 200", "status 200", 1, "\"quantity\":2}")]),
        ["wrong-xml"] = new("""{"on":"GET /xml","fail":"wrong","replace":{"12.50":"1.25"}}""", [new("GET", "/xml")], [("answer 200", "status 200", 1, "<price>1.25</price>")], OnlyBetween: true),
    };

    public static IEnumerable<object[]> All() =>
        from c in Cases from between in new[] { false, true } from client in new[] { "dotnet", "node" }
        where between || !c.Value.OnlyBetween select new object[] { c.Key, between ? "in-between" : "stand-in", client };

    [Theory, MemberData(nameof(All))]
    public async Task Forced(string name, string mode, string client)
    {
        await Prepare();
        var c = Cases[name]; var between = mode == "in-between";
        await StartTool(between, c.Rules);
        var got = await Client(client, Tool, c.Parallel, c.Calls);
        await Until(() => Task.FromResult(Log().Length >= c.Calls.Length), "log lines");
        await Task.Delay(500); // a hidden retry of the client would arrive now
        var log = Log(); var hits = await Hits();
        var side = between ? $"{hits.Count}" : "-";
        output.WriteLine($"RESULT {name} | {mode} | {client} | client: {string.Join(", ", got.Select(g => $"{g.Outcome} {g.Status}"))} | tool log: arrived {log.Length}, handled {log.Sum(l => l["system"]!.AsArray().Count)} | target's own count: {side}");
        foreach (var l in log) output.WriteLine("  LOG " + l.ToJsonString());
        if (client == "dotnet" && between) output.WriteLine(Sh("docker compose run --rm tool count").Out);

        Assert.Equal(c.Calls.Length, log.Length);
        for (var i = 0; i < c.Calls.Length; i++)
        {
            var want = c.Want[i];
            Assert.Equal(want.Client, $"{got[i].Outcome} {got[i].Status}");
            Assert.StartsWith(want.Log, (string)log[i]["got"]!);
            Assert.Equal(want.Handled, log[i]["system"]!.AsArray().Count);
            Assert.Contains(want.Text, got[i].Text);
            Assert.Equal(c.Calls[i].Body ?? "", (string)log[i]["body"]!);
            Assert.Equal("k-1", (string)log[i]["key"]!);
            Assert.True(got[i].Ms >= c.MinMs);
        }
        if (name == "wrong") Assert.Contains("\"quantity\":2}", log[0]["system"]![0]!["body"]!.ToString());
        if (between) Assert.Equal(c.Want.Sum(w => w.Handled), hits.Count);
        else Assert.Empty(hits);
    }

    [Theory, InlineData("dotnet"), InlineData("node")]
    public async Task Without_a_rule_nothing_changes(string client)
    {
        await Prepare();
        await StartTool(true, "");
        Call[] calls = [Post, Get, Delete, new("GET", "/gzip"), new("GET", "/cookies"), new("GET", "/empty"), new("GET", "/moved"), new("GET", "/chunks"), new("GET", "/binary"),
            new("GET", "/unknown?q=a%20b&q=%C3%A9"), new("PUT", "/echo", "{\"name\":\"Zoë ✓\"}"), new("POST", "/orders", Order), new("HEAD", "/orders/A-1")];
        var direct = await Client(client, Target, false, calls); var hitsDirect = await Hits();
        var via = await Client(client, Tool, false, calls); var hitsVia = await Hits();
        static string Shown(Got g) => $"{g.Outcome} {g.Status} {g.Body} " + string.Join(" ; ", g.Headers.Where(h => !h.StartsWith("date:", StringComparison.OrdinalIgnoreCase) && !h.StartsWith("connection:", StringComparison.OrdinalIgnoreCase) && !h.StartsWith("keep-alive:", StringComparison.OrdinalIgnoreCase)).Order());
        static string Seen(JsonNode h)
        {
            var raw = h["headers"]!.AsArray().Select(x => (string)x!).ToArray();
            return $"{h["method"]} {h["url"]} {h["body"]} " + string.Join(" ; ", raw.Chunk(2).Where(p => p[0].ToLower() is not ("host" or "connection")).Select(p => $"{p[0]}: {p[1]}"));
        }
        Assert.Equal(calls.Length, hitsDirect.Count); Assert.Equal(calls.Length, hitsVia.Count);
        for (var i = 0; i < calls.Length; i++)
        {
            output.WriteLine($"SAME? {calls[i].Method} {calls[i].Path}: client {Shown(direct[i]) == Shown(via[i])}, target {Seen(hitsDirect[i]!) == Seen(hitsVia[i]!)}");
            Assert.Equal(Shown(direct[i]), Shown(via[i])); Assert.Equal(Seen(hitsDirect[i]!), Seen(hitsVia[i]!));
        }
    }

    [Theory]
    [InlineData("""{"on":"POST /orders","fail":"lots"}""", "must be one of")]
    [InlineData("""{"on":"POST /orders","fail":"slow"}""", "needs \"seconds\"")]
    [InlineData("""{"on":"POST /orders","fail":"lost","cal":1}""", "unknown \"cal\"")]
    public async Task A_wrong_rule_file_stops_the_tool(string rule, string message)
    {
        await Prepare();
        File.WriteAllText(Path.Combine(Dir, "rules.json"), $$"""{ "rules": [{{rule}}] }""");
        var run = Sh("docker compose down; docker compose run --rm tool");
        output.WriteLine(run.Out);
        Assert.NotEqual(0, run.Code); Assert.Contains(message, run.Out);
    }

    [Fact]
    public async Task Probe_MockServer()
    {
        await Prepare();
        var run = Sh("bash test/mockserver-probe.sh"); output.WriteLine(run.Out);
        await Hits();
    }
}
