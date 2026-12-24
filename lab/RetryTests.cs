using System.Diagnostics;
using System.Net;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Testcontainers.Kafka;
using Xunit;
using Xunit.Abstractions;

// A small HTTP API that can refuse connections, answer 503 or hang.
public sealed class Api : IDisposable
{
    public volatile string Mode = "up";
    readonly int _port; HttpListener? _l;
    public Uri Url => new($"http://127.0.0.1:{_port}/");
    public Api(int port) { _port = port; Listen(); }
    void Listen()
    {
        var l = new HttpListener(); l.Prefixes.Add($"http://127.0.0.1:{_port}/"); l.Start(); _l = l;
        _ = Task.Run(async () =>
        {
            while (true)
            {
                HttpListenerContext c;
                try { c = await l.GetContextAsync(); } catch { return; }
                _ = Task.Run(async () =>
                {
                    try
                    {
                        if (Mode == "hang") await Task.Delay(5000);
                        c.Response.StatusCode = Mode == "503" ? 503 : 200; c.Response.Close();
                    }
                    catch { }
                });
            }
        });
    }
    public void Down(string how) { Mode = how; if (how == "refused") { _l!.Close(); } }
    public void Up() { var was = Mode; Mode = "up"; if (was == "refused") Listen(); }
    public void Dispose() => _l?.Close();
}

public class RetryTests(ITestOutputHelper output)
{
    const int MaxAttempts = 5;
    readonly ILogger log = NullLogger.Instance;
    readonly List<string> _dead = [];
    readonly List<string> _applied = [];
    bool _httpCase;
    Func<string, CancellationToken, Task> _handle = null!;

    bool IsTransient(Exception ex) => _httpCase ? WithHttp(ex) : AsOnThePage(ex);

    static bool AsOnThePage(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        TimeoutException => true,
        _ => ex.InnerException is { } inner && AsOnThePage(inner),
    };

    static bool WithHttp(Exception ex) => ex switch
    {
        NpgsqlException { IsTransient: true } => true,
        TimeoutException => true,
        HttpRequestException { StatusCode: null or HttpStatusCode.TooManyRequests or HttpStatusCode.BadGateway
            or HttpStatusCode.ServiceUnavailable or HttpStatusCode.GatewayTimeout } => true,
        _ => ex.InnerException is { } inner && WithHttp(inner),
    };

    // The retry loop of the page, with the projector and the dead-letter table replaced.
    async Task HandleWithRetryAsync(string messageId, CancellationToken ct)
    {
        var attempts = 0;
        var outageRetries = 0;
        while (true)
        {
            try
            {
                await _handle(messageId, ct);
                return;
            }
            catch (Exception ex) when (IsTransient(ex) && !ct.IsCancellationRequested)
            {
                outageRetries++;
                var delay = TimeSpan.FromMilliseconds(Math.Min(200 * Math.Pow(2, Math.Min(outageRetries, 8)), 30_000));
                log.LogWarning(ex, "Dependency unavailable while handling {MessageId}, retrying in {Delay}", messageId, delay);
                await Task.Delay(delay, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                if (++attempts < MaxAttempts)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(100 * Math.Pow(2, attempts)), ct);
                    continue;
                }
                _dead.Add(messageId + " " + ex.GetType().Name + "/" + ex.InnerException?.GetType().Name);
                return;
            }
        }
    }

    [Theory]
    [InlineData("none", false)]
    [InlineData("refused", false)]
    [InlineData("503", false)]
    [InlineData("hang", false)]
    [InlineData("refused", true)]
    [InlineData("503", true)]
    public async Task Api_down_for_20_seconds(string fault, bool httpCase)
    {
        _httpCase = httpCase;
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await kafka.StartAsync();
        var servers = kafka.GetBootstrapAddress();
        using (var p = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = servers, EnableIdempotence = true }).Build())
        {
            for (var i = 0; i < 300; i++) p.Produce("orders", new Message<string, string> { Key = "k" + i % 30, Value = i.ToString() });
            p.Flush(TimeSpan.FromSeconds(30));
        }
        using var api = new Api(5200 + Random.Shared.Next(500));
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(1) };
        var calls = 0; Task? outage = null;
        _handle = async (id, ct) =>
        {
            if (++calls == 21 && fault != "none") { api.Down(fault); outage = Task.Run(async () => { await Task.Delay(20_000); api.Up(); }); }
            using var r = await http.PostAsync(api.Url, new StringContent(id), ct);
            r.EnsureSuccessStatusCode();
            _applied.Add(id);
        };

        using var stop = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        { BootstrapServers = servers, GroupId = "g", AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false }).Build();
        consumer.Subscribe("orders");
        var clock = Stopwatch.StartNew();
        while (_applied.Count + _dead.Count < 300)
        {
            var result = consumer.Consume(stop.Token);
            await HandleWithRetryAsync(result.Message.Value, stop.Token);
            consumer.Commit(result);
        }
        consumer.Close();
        if (outage is not null) await outage;
        output.WriteLine($"RESULT fault={fault} httpCase={httpCase}: applied {_applied.Count}, dead-lettered {_dead.Count}, {clock.Elapsed.TotalSeconds:0} s; first: {_dead.FirstOrDefault()}");
    }
}
