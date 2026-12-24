using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit.Abstractions;

namespace Orders.Tests;

public class F3_BrokerPausedTests(ITestOutputHelper output) : F3_BrokerHang(output)
{
    [Fact]
    public Task A_frozen_broker_does_not_keep_a_transaction_open_for_minutes() => RunAsync(pause: true);
}

public class F3_BrokerStoppedTests(ITestOutputHelper output) : F3_BrokerHang(output)
{
    [Fact]
    public Task A_stopped_broker_does_not_keep_a_transaction_open_for_minutes() => RunAsync(pause: false);
}

public abstract class F3_BrokerHang(ITestOutputHelper output) : S13
{
    protected async Task RunAsync(bool pause)
    {
        await using var kafka = await StartOwnKafkaAsync();
        var warnings = new RelayWarnings();
        await using var app = NewApp(web => web.ConfigureServices(s => s.AddSingleton<ILoggerProvider>(warnings)));
        var http = app.CreateClient();
        var before = Guid.NewGuid();
        await PlaceAsync(http, before);
        Assert.True(await WithinAsync(TimeSpan.FromSeconds(40), async () => await StatusAsync(http, before) == "Placed"), "The pipeline did not start");
        var vacuumBefore = await VacuumAsync();

        if (pause) await kafka.PauseAsync(); else await kafka.StopAsync();
        await PlaceAsync(http, Guid.NewGuid());
        var placed = DateTime.UtcNow;
        Assert.True(await WithinAsync(TimeSpan.FromSeconds(10), async () => await OldestAsync() is not null), "The relay did not start a transaction");
        var first = (await OldestAsync())!.Value;

        await Task.Delay(TimeSpan.FromSeconds(3));
        await ExecuteAsync("delete from outbox where published_at is not null"); // e.g. a cleanup, while the relay waits
        var vacuumDuring = await VacuumAsync();

        // Follow this one transaction until it ends (at most 6 minutes).
        var clock = Stopwatch.StartNew();
        var open = TimeSpan.Zero;
        while (clock.Elapsed < TimeSpan.FromMinutes(6) && await OldestAsync() is { } now && now.Start == first.Start)
        {
            open = now.Age;
            await Task.Delay(250);
        }
        var ended = Stopwatch.StartNew();
        var again = await WithinAsync(TimeSpan.FromSeconds(10), async () => await OldestAsync() is { } next && next.Start != first.Start && next.Age > TimeSpan.FromSeconds(1));
        var firstWarning = warnings.Times.Where(t => t > placed).Select(t => (double?)(t - placed).TotalSeconds).FirstOrDefault();

        output.WriteLine($"RESULT broker={(pause ? "paused" : "stopped")} open={open.TotalSeconds:F1}s state={first.State} nextTransactionOver1s={again} after={ended.Elapsed.TotalSeconds:F1}s firstRelayWarning={firstWarning:F1}s");
        output.WriteLine($"RESULT vacuum before: {vacuumBefore}");
        output.WriteLine($"RESULT vacuum during: {vacuumDuring}");
        if (pause) await kafka.UnpauseAsync();
        Assert.True(open < TimeSpan.FromSeconds(60), $"The relay's transaction stayed open for {open.TotalSeconds:F0} s while the broker was away");
    }

    private async Task<(DateTime Start, TimeSpan Age, string State)?> OldestAsync()
    {
        await using var cmd = Db.CreateCommand("""
            select xact_start, clock_timestamp() - xact_start, state from pg_stat_activity
            where datname = current_database() and application_name = 'service' and state = 'idle in transaction'
              and clock_timestamp() - xact_start > interval '500 ms'
            order by xact_start limit 1
            """);
        await using var row = await cmd.ExecuteReaderAsync();
        return await row.ReadAsync() ? (row.GetDateTime(0), row.GetTimeSpan(1), row.GetString(2)) : null;
    }

    private async Task<string> VacuumAsync()
    {
        await using var conn = await Db.OpenConnectionAsync();
        var line = "";
        conn.Notice += (_, e) => line += string.Join(" ", e.Notice.MessageText.Split('\n').Where(l => l.StartsWith("tuples:")));
        await using var cmd = new NpgsqlCommand("vacuum (verbose) outbox", conn);
        await cmd.ExecuteNonQueryAsync();
        return line;
    }
}
