using System.Net.Http.Json;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Npgsql;
using Testcontainers.PostgreSql;

namespace NetworkLatency.Tests;

// PostgreSQL behind Toxiproxy (https://github.com/Shopify/toxiproxy). The tests connect to the proxy, and the proxy
// forwards to PostgreSQL over a Docker network. A "latency" toxic on the downstream (server to client) direction delays
// every chunk of data the server sends by a fixed time, so every request/response round trip costs that much more.
// Toxiproxy is driven through its HTTP API on port 8474; there is no client library in between.
public sealed class ToxiproxyFixture : IAsyncLifetime
{
    public const string Image = "ghcr.io/shopify/toxiproxy:2.12.0";
    const int ProxyPort = 8666;

    readonly INetwork _network = new NetworkBuilder().Build();
    readonly PostgreSqlContainer _postgres;
    readonly IContainer _toxiproxy;
    HttpClient _api = null!;

    public ToxiproxyFixture()
    {
        // log_statement=all with the application name as line prefix: ServerLogAsync shows what one client really sent.
        _postgres = new PostgreSqlBuilder("postgres:17-alpine").WithNetwork(_network).WithNetworkAliases("pg")
            .WithCommand("-c", "log_statement=all", "-c", "log_line_prefix=%a|")
            .Build();
        _toxiproxy = new ContainerBuilder()
            .WithImage(Image)
            .WithNetwork(_network)
            .WithPortBinding(8474, true)
            .WithPortBinding(ProxyPort, true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPort(8474).ForPath("/version")))
            .Build();
    }

    /// <summary>Connection string that goes through the proxy.</summary>
    public string ProxiedConnectionString { get; private set; } = "";

    /// <summary>Connection string that goes straight to PostgreSQL (for setup and checks).</summary>
    public string DirectConnectionString => _postgres.GetConnectionString();

    public async Task InitializeAsync()
    {
        await _network.CreateAsync();
        await Task.WhenAll(_postgres.StartAsync(), _toxiproxy.StartAsync());
        _api = new HttpClient { BaseAddress = new Uri($"http://{_toxiproxy.Hostname}:{_toxiproxy.GetMappedPublicPort(8474)}") };
        var created = await _api.PostAsJsonAsync("/proxies", new { name = "pg", listen = $"0.0.0.0:{ProxyPort}", upstream = "pg:5432", enabled = true });
        created.EnsureSuccessStatusCode();
        ProxiedConnectionString = new NpgsqlConnectionStringBuilder(_postgres.GetConnectionString())
        {
            Host = _toxiproxy.Hostname,
            Port = _toxiproxy.GetMappedPublicPort(ProxyPort),
        }.ConnectionString;
    }

    /// <summary>Delays every chunk the server sends to the client by <paramref name="ms"/> milliseconds.</summary>
    public async Task SetLatencyAsync(int ms)
    {
        await ClearAsync();
        if (ms <= 0) return;
        var r = await _api.PostAsJsonAsync("/proxies/pg/toxics",
            new { name = "latency", type = "latency", stream = "downstream", toxicity = 1.0, attributes = new { latency = ms, jitter = 0 } });
        r.EnsureSuccessStatusCode();
    }

    public async Task ClearAsync()
    {
        var r = await _api.DeleteAsync("/proxies/pg/toxics/latency");
        if (r.StatusCode != System.Net.HttpStatusCode.NotFound) r.EnsureSuccessStatusCode();
    }

    /// <summary>The statements PostgreSQL logged for connections with this Application Name, in order.</summary>
    public async Task<List<string>> ServerLogAsync(string applicationName)
    {
        await Task.Delay(500);   // let the server flush its log
        var (stdout, stderr) = await _postgres.GetLogsAsync(timestampsEnabled: false);
        var result = new List<string>();
        var ours = false;
        foreach (var line in (stdout + "\n" + stderr).Split('\n'))
        {
            if (line.StartsWith(applicationName + "|LOG:"))
            {
                result.Add(string.Join(' ', line[(applicationName.Length + 5)..].Split(' ', StringSplitOptions.RemoveEmptyEntries)));
                ours = true;
            }
            else if (ours && line.StartsWith('\t'))
            {
                if (!result[^1].EndsWith(" [...]")) result[^1] += " [...]";   // a statement that continues on more lines
            }
            else ours = false;
        }
        return result;
    }

    public async Task DisposeAsync()
    {
        _api?.Dispose();
        await _toxiproxy.DisposeAsync();
        await _postgres.DisposeAsync();
        await _network.DisposeAsync();
    }
}

[CollectionDefinition("toxiproxy")]
public sealed class ToxiproxyCollection : ICollectionFixture<ToxiproxyFixture>;
