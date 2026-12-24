using System.Diagnostics;
using Xunit.Abstractions;

namespace SampleReview.Tests;

public class F3_BrokerOutageTests(ITestOutputHelper output) : ReviewTest
{
    /// <summary>Takes about 5 minutes per case on the reviewed code: it waits until the transaction ends.</summary>
    [Theory]
    [InlineData("frozen")]  // connections hang
    [InlineData("stopped")] // connections are refused
    public async Task An_unavailable_broker_does_not_keep_a_transaction_open_for_minutes(string broker)
    {
        await using var app = NewReplica();
        var http = app.CreateClient();
        await WarmUpAsync(http);

        if (broker == "frozen") await Kafka.PauseAsync(); else await Kafka.StopAsync();
        await PlaceAsync(http, Guid.NewGuid());
        (DateTime Start, TimeSpan Age) transaction = default;
        Assert.True(await WithinAsync(20, async () => (transaction = await RelayTransactionAsync()) != default), "The relay did not start a transaction");

        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < TimeSpan.FromMinutes(6) && await RelayTransactionAsync() is var now && now.Start == transaction.Start)
        {
            transaction = now;
            await Task.Delay(250);
        }
        if (broker == "frozen") await Kafka.UnpauseAsync();

        output.WriteLine($"Broker {broker}: transaction open for {transaction.Age.TotalSeconds:F1} s");
        Assert.True(transaction.Age < TimeSpan.FromSeconds(60),
            $"Finding F3: with a {broker} broker, the relay kept one database transaction open for {transaction.Age.TotalSeconds:F0} seconds");
    }

    /// <summary>The oldest transaction that has been waiting for its client for a while; default if there is none.</summary>
    private async Task<(DateTime Start, TimeSpan Age)> RelayTransactionAsync()
    {
        await using var cmd = Db.CreateCommand("""
            select xact_start, clock_timestamp() - xact_start
            from pg_stat_activity
            where state = 'idle in transaction' and clock_timestamp() - xact_start > interval '500 ms'
            order by xact_start
            limit 1
            """);
        await using var reader = await cmd.ExecuteReaderAsync();
        return await reader.ReadAsync() ? (reader.GetDateTime(0), reader.GetTimeSpan(1)) : default;
    }
}
