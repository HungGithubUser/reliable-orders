using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.AI;

// dotnet App.dll run <runs> <parallel> <case=versions> ...     for example: run 50 8 3b=L,K,C,KC
await Db.Schema();
if (args[0] != "run") { await Cases.Step(args); return; }

Console.WriteLine($"VERSIONS .NET {Environment.Version}, Microsoft.Agents.AI {V(typeof(Microsoft.Agents.AI.ChatClientAgent))}, Microsoft.Extensions.AI {V(typeof(FunctionInvokingChatClient))}, Npgsql {V(typeof(Npgsql.NpgsqlConnection))}, {await Db.Text("select version()")}");
int runs = int.Parse(args[1]), parallel = int.Parse(args[2]);
foreach (var spec in args.Skip(3))
{
    var name = spec.Split('=')[0];
    foreach (var version in spec.Split('=')[1].Split(','))
        await Parallel.ForEachAsync(Enumerable.Range(0, runs), new ParallelOptions { MaxDegreeOfParallelism = parallel }, async (_, _) =>
        {
            var c = new Conversation($"{name}-{version}-{Guid.NewGuid():N}", version);
            var result = new Result();
            try { await Cases.All[name](c, result); }
            catch (Exception e) { result.Errors.Add("HARNESS " + e.GetType().Name + ": " + e.Message); }
            var saved = await Db.Orders(c.Id);
            // Every saved order must be one that the person saw and approved.
            var wrong = saved.Count(o => !result.Approved.Contains(o));
            Console.WriteLine("RUN|" + JsonSerializer.Serialize(new { @case = name, version, id = c.Id, orders = saved.Count, right = result.Right, different = wrong, approved = result.Approved, saved, toolRuns = c.ToolRuns, result.OffsetMs, errors = result.Errors }));
        });
}

static string V(Type t) => t.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion.Split('+')[0];

public sealed class Result
{
    /// <summary>Orders the person saw and approved.</summary>
    public List<Order> Approved = [];
    public int Right = 1;
    public int? OffsetMs;
    public List<string> Errors = [];
    public async Task Try(Func<Task> f) { try { await f(); } catch (Exception e) { lock (Errors) Errors.Add(e.GetType().Name + ": " + e.Message); } }
}

public static partial class Cases
{
    public static readonly Order Ten = new("bolt M8", 10, "Dock 1");
    public static readonly Dictionary<string, Func<Conversation, Result, Task>> All = new();
    static partial void AddLocal();
    static partial void LocalStep(string[] args, ref Task? task);
    public static async Task Step(string[] args) { Task? t = null; LocalStep(args, ref t); await t!; }

    static Cases()
    {
        // Two approvals at once, each with its own copy of the stored session.
        All["3b"] = async (c, r) =>
        {
            c.ModelDelayMs = 50;
            var q = (await c.Ask(Ten))[0];
            r.Approved.Add(q.Seen);
            var a = await c.Decide(q, true); var b = await c.Decide(q, true);
            r.OffsetMs = Random.Shared.Next(0, 101);
            await Task.WhenAll(r.Try(() => c.Answer(a)), r.Try(async () => { await Task.Delay(r.OffsetMs.Value); await c.Answer(b); }));
        };
        AddLocal();
    }
}
