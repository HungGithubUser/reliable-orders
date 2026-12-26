using System.ComponentModel;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.Agents.AI;
using Microsoft.Extensions.AI;
using Npgsql;

public sealed record Order(string Item, int Qty, string Address);

/// <summary>A question shown to the person: the request of the library and the arguments as shown.</summary>
public sealed record Question(ToolApprovalRequestContent Request, Order Seen);

/// <summary>One text line "order item|qty|address" gives one tool call. After tool results it gives a text.</summary>
public sealed class ScriptedModel(int delayMs, bool failAfterTool) : IChatClient
{
    public static Func<string> NewCallId = () => "call_" + Guid.NewGuid().ToString("N");

    public async Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken ct = default)
    {
        if (delayMs > 0) await Task.Delay(delayMs, ct);
        var last = messages.LastOrDefault();
        if (last?.Role == ChatRole.User && last.Text.StartsWith("order "))
        {
            var calls = last.Text.Split('\n').Select(line =>
            {
                var p = line["order ".Length..].Split('|');
                return (AIContent)new FunctionCallContent(NewCallId(), "save_order",
                    new Dictionary<string, object?> { ["item"] = p[0], ["qty"] = int.Parse(p[1]), ["address"] = p[2] });
            }).ToList();
            return new ChatResponse(new ChatMessage(ChatRole.Assistant, calls));
        }
        if (failAfterTool) throw new HttpRequestException("model answered 503");
        return new ChatResponse(new ChatMessage(ChatRole.Assistant, "Done."));
    }

    public async IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, [EnumeratorCancellation] CancellationToken ct = default)
    {
        foreach (var u in (await GetResponseAsync(messages, options, ct)).ToChatResponseUpdates()) yield return u;
    }

    public object? GetService(Type type, object? key = null) => type.IsInstanceOfType(this) ? this : null;
    public void Dispose() { }
}

public static class Db
{
    public static readonly NpgsqlDataSource Source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("PG")!);

    public static async Task Schema() => await Exec("""
        create table if not exists sessions(id text primary key, body text not null);
        create table if not exists orders(id bigserial primary key, session_id text not null, op_key text unique, item text not null, qty int not null, address text not null);
        create index if not exists orders_session on orders(session_id);
        create table if not exists shown(session_id text, call_id text, item text not null, qty int not null, address text not null, decision text, primary key(session_id, call_id));
        """);

    public static async Task<int> Exec(string sql, params object[] args)
    {
        await using var c = Source.CreateCommand(sql);
        foreach (var a in args) c.Parameters.Add(new NpgsqlParameter { Value = a });
        return await c.ExecuteNonQueryAsync();
    }

    public static async Task<string?> Text(string sql, params object[] args)
    {
        await using var c = Source.CreateCommand(sql);
        foreach (var a in args) c.Parameters.Add(new NpgsqlParameter { Value = a });
        return (await c.ExecuteScalarAsync()) as string;
    }

    public static async Task<List<Order>> Orders(string session)
    {
        await using var c = Source.CreateCommand("select item, qty, address from orders where session_id=$1 order by id");
        c.Parameters.Add(new NpgsqlParameter { Value = session });
        await using var r = await c.ExecuteReaderAsync();
        var list = new List<Order>();
        while (await r.ReadAsync()) list.Add(new(r.GetString(0), r.GetInt32(1), r.GetString(2)));
        return list;
    }
}

/// <summary>One conversation in one version (L, K, C, KC, off).</summary>
public sealed class Conversation(string id, string version)
{
    public string Id => id;
    public int ToolRuns;
    public bool KillAfterSave, ModelFails;
    public int ModelDelayMs;
    bool Key => version is "K" or "KC";
    bool Compare => version is "C" or "KC";

    public AIAgent Agent() => new ChatClientAgent(new ScriptedModel(ModelDelayMs, ModelFails), new ChatClientAgentOptions
    {
        DisableApprovalResponseBinding = version == "off",
        ChatOptions = new ChatOptions { Tools = [new ApprovalRequiredAIFunction(AIFunctionFactory.Create(SaveOrder, "save_order"))] },
    });

    [Description("Saves an order.")]
    async Task<string> SaveOrder(string item, int qty, string address)
    {
        Interlocked.Increment(ref ToolRuns);
        var callId = FunctionInvokingChatClient.CurrentContext!.CallContent.CallId;
        if (Compare)
        {
            var ok = await Db.Text("select 'yes' from shown where session_id=$1 and call_id=$2 and decision='approved' and item=$3 and qty=$4 and address=$5", id, callId, item, qty, address);
            if (ok is null) return "Stopped: this is not the order that was approved.";
        }
        if (Key) await Db.Exec("insert into orders(session_id, op_key, item, qty, address) values($1,$2,$3,$4,$5) on conflict (op_key) do nothing", id, id + ":" + callId, item, qty, address);
        else await Db.Exec("insert into orders(session_id, item, qty, address) values($1,$2,$3,$4)", id, item, qty, address);
        if (KillAfterSave) Environment.FailFast("killed after the order was committed");
        return "Saved.";
    }

    public async Task<AgentSession> Load(AIAgent agent)
    {
        var body = await Db.Text("select body from sessions where id=$1", id);
        return body is null ? await agent.CreateSessionAsync() : await agent.DeserializeSessionAsync(JsonDocument.Parse(body).RootElement);
    }

    public async Task Save(AIAgent agent, AgentSession session) =>
        await Db.Exec("insert into sessions values($1,$2) on conflict (id) do update set body=excluded.body", id, (await agent.SerializeSessionAsync(session)).GetRawText());

    /// <summary>One web request: load, run, save.</summary>
    public async Task<AgentResponse> Request(ChatMessage message)
    {
        var agent = Agent();
        var session = await Load(agent);
        var response = await agent.RunAsync(message, session);
        await Save(agent, session);
        return response;
    }

    public async Task<List<Question>> Ask(params Order[] orders) =>
        await Show(await Request(new ChatMessage(ChatRole.User, string.Join('\n', orders.Select(o => $"order {o.Item}|{o.Qty}|{o.Address}")))));

    /// <summary>What the person sees. Our own copy is written at the same moment.</summary>
    public async Task<List<Question>> Show(AgentResponse response)
    {
        var list = new List<Question>();
        foreach (var r in response.Messages.SelectMany(m => m.Contents).OfType<ToolApprovalRequestContent>())
        {
            var call = (FunctionCallContent)r.ToolCall;
            var seen = new Order(call.Arguments!["item"]!.ToString()!, int.Parse(call.Arguments["qty"]!.ToString()!), call.Arguments["address"]!.ToString()!);
            await Db.Exec("insert into shown values($1,$2,$3,$4,$5)", id, call.CallId, seen.Item, seen.Qty, seen.Address);
            list.Add(new(r, seen));
        }
        return list;
    }

    /// <summary>The person decides. First answer counts in our own table.</summary>
    public async Task<ToolApprovalResponseContent> Decide(Question q, bool approved)
    {
        await Db.Exec("update shown set decision=$3 where session_id=$1 and call_id=$2 and decision is null", id, q.Request.ToolCall.CallId, approved ? "approved" : "refused");
        return q.Request.CreateResponse(approved);
    }

    public async Task Answer(params ToolApprovalResponseContent[] answers) => await Request(new ChatMessage(ChatRole.User, [.. answers]));
}
