using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.AspNetCore;
using ModelContextProtocol.Server;
using Npgsql;

namespace McpRetry;

/// <summary>One HTTP request as the server saw it.</summary>
public sealed class RequestLog
{
    public int Seq;
    public long StartMs;
    public long HeadersMs = -1;
    public long EndMs = -1;
    public string Method = "";
    public string Path = "";
    public string ProtocolHeader = "";
    public bool HasSessionHeader;
    public string RpcMethod = "";
    public string RpcId = "";
    public string MetaProtocol = "";
    public string CallId = "";
    public int Status;
    public bool Aborted;

    public override string ToString() =>
        $"http seq={Seq} start={StartMs}ms {Method} {Path} version-header={ProtocolHeader} version-meta={MetaProtocol} session-header={HasSessionHeader} rpc={RpcMethod} rpc-id={RpcId} status={Status} headers-sent={HeadersMs}ms end={EndMs}ms aborted={Aborted}";
}

/// <summary>Shared by the server, the tool and the tests: they run in one process.</summary>
public static class State
{
    public static readonly Stopwatch Clock = Stopwatch.StartNew();
    public static readonly ConcurrentQueue<RequestLog> Requests = new();
    public static readonly ConcurrentQueue<(string CallId, long Ms, string Text)> ToolEvents = new();
    public static readonly ConcurrentDictionary<string, int> Executions = new();
    public static NpgsqlDataSource Db = null!;
    public static int Active;
    static int _seq;

    public static int NextSeq() => Interlocked.Increment(ref _seq);
    public static void Tool(string callId, int n, string text) => ToolEvents.Enqueue((callId, Clock.ElapsedMilliseconds, $"tool execution {n}: {text}"));
}

[McpServerToolType]
public sealed class OrderTools
{
    /// <param name="mode">work-first: wait, then save. insert-first: save, then wait. first-slow: the first execution for a call waits <paramref name="seconds"/>, later ones 2 s. progress-first: report progress, wait, then save.</param>
    [McpServerTool(Name = "place_order"), Description("Saves one order.")]
    public static async Task<string> PlaceOrder(
        string callId, int seconds, bool obey, string mode, string operationKey,
        IProgress<ProgressNotificationValue> progress, CancellationToken cancellationToken)
    {
        var n = State.Executions.AddOrUpdate(callId, 1, (_, old) => old + 1);
        Interlocked.Increment(ref State.Active);
        State.Tool(callId, n, "start");
        using var registration = cancellationToken.Register(() => State.Tool(callId, n, "the tool's cancellation token fired"));
        var token = obey ? cancellationToken : CancellationToken.None;
        try
        {
            var work = TimeSpan.FromSeconds(mode == "first-slow" && n > 1 ? 2 : seconds);
            long id;
            if (mode == "insert-first")
            {
                id = await InsertAsync(callId, operationKey, token);
                State.Tool(callId, n, $"saved order {id}");
                await Task.Delay(work, token);
            }
            else
            {
                if (mode == "progress-first")
                {
                    progress.Report(new ProgressNotificationValue { Progress = 1, Total = 2, Message = "started" });
                }

                await Task.Delay(work, token);
                id = await InsertAsync(callId, operationKey, token);
                State.Tool(callId, n, $"saved order {id}");
            }

            State.Tool(callId, n, "returned");
            return $"order {id}";
        }
        catch (OperationCanceledException)
        {
            State.Tool(callId, n, "stopped by cancellation");
            throw;
        }
        finally
        {
            Interlocked.Decrement(ref State.Active);
        }
    }

    static async Task<long> InsertAsync(string callId, string operationKey, CancellationToken token)
    {
        await using var insert = State.Db.CreateCommand(
            "insert into orders (call_id, operation_key) values ($1, $2) on conflict (operation_key) do nothing returning id");
        insert.Parameters.AddWithValue(callId);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = operationKey.Length == 0 ? DBNull.Value : operationKey });
        var id = await insert.ExecuteScalarAsync(token);
        if (id is long saved)
        {
            return saved;
        }

        // The unique index refused the row: an order with this operation key exists already. Return that one.
        await using var select = State.Db.CreateCommand("select id from orders where operation_key = $1");
        select.Parameters.AddWithValue(operationKey);
        return (long)(await select.ExecuteScalarAsync(token))!;
    }
}

public static class Server
{
    public const string Schema = """
        create table orders (
            id bigint generated always as identity primary key,
            call_id text not null,
            operation_key text null,
            created_at timestamptz not null default now()
        );
        create unique index ux_orders_operation_key on orders (operation_key);
        """;

    /// <summary>Starts a real Kestrel server on a free local port and returns it with its MCP endpoint address.</summary>
    public static async Task<(WebApplication App, Uri Endpoint)> StartAsync(HttpServerSessionMode? sessionMode)
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddMcpServer()
            .WithHttpTransport(options =>
            {
                // null keeps the default of the SDK.
                if (sessionMode is { } mode)
                {
                    options.SessionMode = mode;
                }
            })
            .WithTools<OrderTools>();

        var app = builder.Build();
        app.Use(LogRequestAsync);
        app.MapMcp("/mcp");
        await app.StartAsync();
        return (app, new Uri(app.Urls.First() + "/mcp"));
    }

    static async Task LogRequestAsync(HttpContext context, RequestDelegate next)
    {
        var log = new RequestLog
        {
            Seq = State.NextSeq(),
            StartMs = State.Clock.ElapsedMilliseconds,
            Method = context.Request.Method,
            Path = context.Request.Path,
            ProtocolHeader = context.Request.Headers["MCP-Protocol-Version"].ToString(),
            HasSessionHeader = context.Request.Headers.ContainsKey("Mcp-Session-Id"),
        };
        State.Requests.Enqueue(log);

        if (HttpMethods.IsPost(context.Request.Method))
        {
            context.Request.EnableBuffering();
            using var reader = new StreamReader(context.Request.Body, Encoding.UTF8, leaveOpen: true);
            var body = await reader.ReadToEndAsync();
            context.Request.Body.Position = 0;
            try
            {
                using var json = JsonDocument.Parse(body);
                var root = json.RootElement;
                log.RpcMethod = root.TryGetProperty("method", out var method) ? method.ToString() : "";
                log.RpcId = root.TryGetProperty("id", out var id) ? id.ToString() : "";
                if (root.TryGetProperty("params", out var p) && p.ValueKind == JsonValueKind.Object)
                {
                    if (p.TryGetProperty("_meta", out var meta) && meta.ValueKind == JsonValueKind.Object &&
                        meta.TryGetProperty("io.modelcontextprotocol/protocolVersion", out var version))
                    {
                        log.MetaProtocol = version.ToString();
                    }

                    if (p.TryGetProperty("arguments", out var arguments) && arguments.ValueKind == JsonValueKind.Object &&
                        arguments.TryGetProperty("callId", out var callId))
                    {
                        log.CallId = callId.ToString();
                    }
                }
            }
            catch (JsonException)
            {
                log.RpcMethod = "(body is not JSON)";
            }
        }

        context.Response.OnStarting(() =>
        {
            log.HeadersMs = State.Clock.ElapsedMilliseconds;
            return Task.CompletedTask;
        });

        try
        {
            await next(context);
        }
        finally
        {
            log.Status = context.Response.StatusCode;
            log.Aborted = context.RequestAborted.IsCancellationRequested;
            log.EndMs = State.Clock.ElapsedMilliseconds;
        }
    }
}
