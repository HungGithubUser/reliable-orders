using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Text.Json;
using Testcontainers.Kafka;

namespace Orders.Tests;

/// <summary>The first start against a Kafka that no consumer group has used yet. The service runs as its own process: a crash in the
/// native Kafka library ends the whole process, so inside the test host it would take all other tests with it.</summary>
[Collection(nameof(InfrastructureCollection))]
public class NewKafkaStartTests(Infrastructure infra)
{
    [Fact]
    public async Task The_service_survives_its_first_start_against_a_new_Kafka_and_reads_the_lag()
    {
        // With 50 partitions for the offsets topic, as a real Kafka has by default. Testcontainers sets 1, and then the group is ready
        // so soon that the old code passed as well; so did cp-kafka 7.7.1, which the other tests use.
        await using var broker = new KafkaBuilder("apache/kafka:3.9.1").WithEnvironment("KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS", "50").Build();
        await broker.StartAsync();
        var kafka = infra.NewKafkaOptions();
        var port = FreePort();

        var start = new ProcessStartInfo("dotnet", [Path.Combine(AppContext.BaseDirectory, "Orders.Api.dll")])
        {
            WorkingDirectory = AppContext.BaseDirectory,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.Environment["ASPNETCORE_URLS"] = $"http://127.0.0.1:{port}";
        start.Environment["ConnectionStrings__Postgres"] = infra.PostgresConnectionString;
        start.Environment["Kafka__BootstrapServers"] = broker.GetBootstrapAddress();
        start.Environment["Kafka__Topic"] = kafka.Topic;
        start.Environment["Kafka__ConsumerGroup"] = kafka.ConsumerGroup;
        start.Environment["Monitoring__RefreshInterval"] = "00:00:01";

        var log = new ConcurrentQueue<string>();
        using var service = new Process { StartInfo = start };
        service.OutputDataReceived += (_, e) => log.Enqueue(e.Data ?? "");
        service.ErrorDataReceived += (_, e) => log.Enqueue(e.Data ?? "");
        service.Start();
        service.BeginOutputReadLine();
        service.BeginErrorReadLine();
        try
        {
            using var http = new HttpClient();
            for (var deadline = DateTime.UtcNow.AddSeconds(90); !await LagIsKnownAsync(http, port); await Task.Delay(250))
            {
                Assert.False(service.HasExited, $"The service ended with exit code {(service.HasExited ? service.ExitCode : 0)}:\n{string.Join('\n', log)}");
                Assert.True(DateTime.UtcNow < deadline, $"No lag after 90 s:\n{string.Join('\n', log)}");
            }
        }
        finally
        {
            if (!service.HasExited) service.Kill();
            await service.WaitForExitAsync();
        }
    }

    private static async Task<bool> LagIsKnownAsync(HttpClient http, int port)
    {
        try
        {
            var body = await http.GetFromJsonAsync<JsonElement>($"http://127.0.0.1:{port}/health/ready");
            return body.GetProperty("checks").EnumerateArray().Any(c =>
                c.GetProperty("name").GetString() == "consumer" && c.GetProperty("status").GetString() == "Healthy");
        }
        catch (HttpRequestException) { return false; } // not listening yet
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
