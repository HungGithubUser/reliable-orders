using System.Net;
using System.Net.Sockets;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.PostgreSql;

namespace SampleReview.Tests;

public class F1_DatabaseOutageTests : ReviewTest
{
    // A fixed port, because Docker would give the restarted database another one.
    protected override PostgreSqlBuilder Configure(PostgreSqlBuilder postgres) => postgres.WithPortBinding(FreePort(), 5432);

    [Fact]
    public async Task A_15_second_database_outage_does_not_stop_the_service()
    {
        await using var app = NewReplica();
        var http = app.CreateClient();
        await WarmUpAsync(http);
        var lifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();

        await Postgres.StopAsync(); // connections are refused
        var id = Guid.NewGuid();
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = Options.BootstrapServers }).Build())
        {
            await producer.ProduceAsync(Options.Topic, OrderPlacedMessage(id));
        }
        await Task.Delay(TimeSpan.FromSeconds(15));

        Assert.False(lifetime.ApplicationStopping.IsCancellationRequested,
            "Finding F1: the service stopped because the database was unavailable for 15 seconds");

        await Postgres.StartAsync();
        Assert.True(await WithinAsync(60, async () => await StatusAsync(http, id) == "Placed"),
            "Finding F1: the message that arrived during the outage was not applied afterwards");
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
