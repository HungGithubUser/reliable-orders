using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Messaging;
using Xunit.Abstractions;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class ShutdownStress(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public async Task Start_and_stop_300_times()
    {
        var options = infra.NewKafkaOptions();
        await KafkaTopics.EnsureAsync(options);
        var meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<System.Diagnostics.Metrics.IMeterFactory>();
        for (var i = 0; i < 300; i++)
        {
            var monitor = new ConsumerLagMonitor(options, TimeProvider.System, NullLogger<ConsumerLagMonitor>.Instance, meters);
            await monitor.StartAsync(default);
            await Task.Delay(i % 60 * 2);
            await monitor.StopAsync(default);
        }
        output.WriteLine("STRESS survived 300 stops");
    }
}
