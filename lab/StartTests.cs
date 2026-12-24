using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.Kafka;
using Xunit;
using Xunit.Abstractions;

public record Opt(string Mode, string Servers);

public class Loop(Opt o) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        if (o.Mode == "yield") await Task.Yield();
        if (o.Mode == "taskrun") { await Task.Run(() => RunAsync(ct), ct); return; }
        if (o.Mode == "longrunning") { await Task.Factory.StartNew(() => RunAsync(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap(); return; }
        await RunAsync(ct);
    }

    async Task RunAsync(CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = o.Servers, GroupId = "g-" + Guid.NewGuid(), AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true, EnableAutoOffsetStore = false,
        }).Build();
        consumer.Subscribe("empty");
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var r = consumer.Consume(ct);
                await Task.Delay(1, ct);
                consumer.StoreOffset(r);
            }
        }
        catch (OperationCanceledException) { }
        finally { consumer.Close(); }
    }
}

public class StartTests(ITestOutputHelper output)
{
    [Fact]
    public async Task Consume_before_the_first_await()
    {
        await using var kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await kafka.StartAsync();
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.GetBootstrapAddress() }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = "empty", NumPartitions = 1, ReplicationFactor = 1 }]);

        var port = 5100;
        foreach (var mode in new[] { "plain", "yield", "taskrun", "longrunning" })
        {
            port++;
            var b = WebApplication.CreateBuilder();
            b.WebHost.UseUrls($"http://127.0.0.1:{port}");
            b.Services.AddSingleton(new Opt(mode, kafka.GetBootstrapAddress()));
            b.Services.AddHostedService<Loop>();
            var app = b.Build();
            app.MapGet("/", () => "up");
            var clock = Stopwatch.StartNew();
            var start = Task.Run(() => app.StartAsync());
            await Task.WhenAny(start, Task.Delay(10_000));
            var took = clock.Elapsed.TotalSeconds;
            string web;
            using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(3) };
            try { web = await http.GetStringAsync($"http://127.0.0.1:{port}/"); } catch (Exception e) { web = e.GetType().Name; }
            output.WriteLine($"RESULT .NET {Environment.Version} hosting {typeof(BackgroundService).Assembly.GetName().Version} {mode}: started={start.IsCompletedSuccessfully} after {took:0.0} s, web={web}");
            if (start.IsCompletedSuccessfully) await app.StopAsync();
        }
    }
}
