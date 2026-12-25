using System.Collections.Concurrent;
using System.ComponentModel;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;

namespace McpRetry;

/// <summary>Shared by the server, the tool and the tests: they run in one process.</summary>
public static class State
{
    public static NpgsqlDataSource Db = null!;

    /// <summary>The call id of every tools/call request that reached the server.</summary>
    public static readonly ConcurrentQueue<string> ToolCallPosts = new();

    /// <summary>Tools that are still at work.</summary>
    public static int Active;
}

[McpServerToolType]
public sealed class OrderTools
{
    /// <summary>Works for some seconds and then saves one order. It does not look at a cancellation token.</summary>
    [McpServerTool(Name = "place_order"), Description("Saves one order.")]
    public static async Task<string> PlaceOrder(string callId, int seconds, string operationKey)
    {
        Interlocked.Increment(ref State.Active);
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(seconds));
            var id = await InsertAsync(callId, operationKey, CancellationToken.None);
            return $"order {id}";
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

    /// <summary>Starts a real Kestrel server on a free local port, with the SDK's default settings.</summary>
    public static async Task<(WebApplication App, Uri Endpoint)> StartAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddMcpServer().WithHttpTransport().WithTools<OrderTools>();

        var app = builder.Build();
        app.Use(CountToolCallsAsync);
        app.MapMcp("/mcp");
        await app.StartAsync();
        return (app, new Uri(app.Urls.First() + "/mcp"));
    }

    static async Task CountToolCallsAsync(HttpContext context, RequestDelegate next)
    {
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
                if (root.TryGetProperty("method", out var method) && method.GetString() == "tools/call")
                {
                    State.ToolCallPosts.Enqueue(root.GetProperty("params").GetProperty("arguments").GetProperty("callId").GetString()!);
                }
            }
            catch (JsonException)
            {
            }
        }

        await next(context);
    }
}
