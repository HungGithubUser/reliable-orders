using System.Diagnostics;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http.Resilience;
using ModelContextProtocol.Client;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace McpRetry;

/// <summary>PostgreSQL in a container and the MCP server, started once for all tests.</summary>
public sealed class LabFixture : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    WebApplication? _app;

    public Uri Endpoint { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        State.Db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using (var schema = State.Db.CreateCommand(Server.Schema))
        {
            await schema.ExecuteNonQueryAsync();
        }

        (_app, Endpoint) = await Server.StartAsync();
    }

    public async Task DisposeAsync()
    {
        if (_app is not null) await _app.DisposeAsync();
        await State.Db.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

/// <summary>One tool call per test. The tool needs 12 seconds.</summary>
public sealed class OneToolCall(LabFixture lab, ITestOutputHelper output) : IClassFixture<LabFixture>
{
    const string Old = "2025-11-25";
    const string New = "2026-07-28";

    [Fact]
    public async Task Plain_client_saves_one_order()
    {
        var (orders, posts, told) = await CallOnceAsync("plain", New, withKey: false);
        Assert.Equal((1, 1, "success"), (orders, posts, told));
    }

    [Fact]
    public async Task Standard_handler_on_the_older_protocol_saves_one_order()
    {
        var (orders, posts, told) = await CallOnceAsync("standard", Old, withKey: false);
        Assert.Equal((1, 1, "success"), (orders, posts, told));
    }

    [Fact]
    public async Task Standard_handler_saves_the_order_more_than_once()
    {
        var (orders, posts, told) = await CallOnceAsync("standard", New, withKey: false);
        Assert.True(orders > 1, $"{orders} orders");
        Assert.Equal(orders, posts);
        Assert.Equal("TimeoutRejectedException", told);
    }

    [Fact]
    public async Task Repair_1_operation_key_saves_one_order()
    {
        var (orders, posts, told) = await CallOnceAsync("standard", New, withKey: true);
        Assert.Equal(1, orders);
        Assert.True(posts > 1, $"{posts} POSTs");
        Assert.Equal("TimeoutRejectedException", told);
    }

    [Fact]
    public async Task Repair_2_retries_off_for_post_saves_one_order_and_the_caller_gets_a_timeout()
    {
        var (orders, posts, told) = await CallOnceAsync("retries off for POST", New, withKey: false);
        Assert.Equal((1, 1, "TimeoutRejectedException"), (orders, posts, told));
    }

    async Task<(int Orders, int Posts, string Told)> CallOnceAsync(string kind, string protocol, bool withKey)
    {
        var services = new ServiceCollection();
        var http = services.AddHttpClient("mcp");
        switch (kind)
        {
            case "plain":
                break;
            case "standard":
                http.AddStandardResilienceHandler();
                break;
            case "retries off for POST":
                http.AddStandardResilienceHandler(options => options.Retry.DisableForUnsafeHttpMethods());
                break;
            default:
                throw new ArgumentException(kind);
        }

        await using var provider = services.BuildServiceProvider();
        var httpClient = provider.GetRequiredService<IHttpClientFactory>().CreateClient("mcp");
        var transport = new HttpClientTransport(
            new HttpClientTransportOptions { Endpoint = lab.Endpoint, TransportMode = HttpTransportMode.StreamableHttp },
            httpClient);

        var callId = Guid.NewGuid().ToString();
        var arguments = new Dictionary<string, object?>
        {
            ["callId"] = callId,
            ["seconds"] = 12,
            // The caller makes the key once per tool call. A retry sends the same body, so it has the same key.
            ["operationKey"] = withKey ? Guid.NewGuid().ToString() : "",
        };

        string told, agreed;
        var clock = Stopwatch.StartNew();
        await using (var client = await McpClient.CreateAsync(transport, new McpClientOptions { ProtocolVersion = protocol }))
        {
            agreed = client.NegotiatedProtocolVersion ?? "(none)";
            try
            {
                var result = await client.CallToolAsync("place_order", arguments);
                told = result.IsError == true ? "tool error" : "success";
            }
            catch (Exception e)
            {
                told = e.GetType().Name;
            }
        }

        var seconds = clock.Elapsed.TotalSeconds;

        // The tool can still be at work after its caller gave up: wait for it before counting.
        for (var quiet = 0; quiet < 15; quiet = Volatile.Read(ref State.Active) == 0 ? quiet + 1 : 0)
        {
            await Task.Delay(100);
        }

        await using var count = State.Db.CreateCommand("select count(*) from orders where call_id = $1");
        count.Parameters.AddWithValue(callId);
        var orders = (int)(long)(await count.ExecuteScalarAsync())!;
        var posts = State.ToolCallPosts.Count(id => id == callId);
        output.WriteLine($"RESULT {kind}{(withKey ? " + operation key" : "")}, protocol {agreed}: {posts} POST, {orders} order(s), the caller got {told} after {seconds:0.0} s");
        return (orders, posts, told);
    }
}
