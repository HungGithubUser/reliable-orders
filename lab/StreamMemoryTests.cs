using System.Diagnostics;
using System.Globalization;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace D43b.EfStream;

// Question B2. Peak memory of one large streamed query (AsAsyncEnumerable, no tracking) with EnableRetryOnFailure on and off.
public sealed class StreamMemoryTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").WithName($"d43b-postgres-{Guid.NewGuid():N}")
        .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 1_000_000_000).Build();
    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var conn = new NpgsqlConnection(_postgres.GetConnectionString());
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("create table lines (id int primary key, text text not null); insert into lines select i, rpad(i::text, 1000, 'x') from generate_series(1, 200000) i; analyze lines", conn);
        await cmd.ExecuteNonQueryAsync();
    }
    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    sealed record Usage(double Peak, double Live);

    async Task<Usage> RunAsync(string retry, int rows, string mode)
    {
        var info = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in new[] { typeof(Program).Assembly.Location, _postgres.GetConnectionString(), retry, rows.ToString(), mode }) info.ArgumentList.Add(a);
        using var p = Process.Start(info)!;
        var stderr = p.StandardError.ReadToEndAsync();
        var line = (await p.StandardOutput.ReadToEndAsync()).Split('\n').FirstOrDefault(l => l.StartsWith("OUT "));
        await p.WaitForExitAsync();
        Assert.True(line != null, await stderr);
        var f = line!.Split(' ');
        Assert.Equal(rows, int.Parse(f[1]));
        Assert.Equal(rows * 1000L, long.Parse(f[2]));
        double D(int i) => double.Parse(f[i], CultureInfo.InvariantCulture);
        output.WriteLine($"RESULT retry {retry}, {rows} rows, {mode}: peak {f[3]} MB (before the query {f[4]}), live heap {(mode == "list" ? "with the list" : "at the first row")} {f[5]} MB, first row after {f[6]} s");
        return new Usage(D(3), D(5));
    }

    [Fact]
    public async Task Peak_memory_of_one_streamed_query()
    {
        var cache = "/sys/devices/system/cpu/cpu0/cache/index3/size";
        output.WriteLine($"RESULT machine: {Environment.ProcessorCount} CPUs, L3 cache {(File.Exists(cache) ? File.ReadAllText(cache).Trim() : "unknown")}, {File.ReadLines("/proc/cpuinfo").First(l => l.StartsWith("model name"))}");
        var off = await RunAsync("off", 200_000, "stream");
        var on = await RunAsync("on", 200_000, "stream");
        var offSmall = await RunAsync("off", 50_000, "stream");
        var onSmall = await RunAsync("on", 50_000, "stream");
        var list = await RunAsync("off", 200_000, "list");

        // The peak without retry differs per machine (122 and 189 MB seen), so it is compared with the other cases, not with a fixed number.
        Assert.True(off.Peak < on.Peak / 2);
        Assert.InRange(off.Live, 0, 20);
        Assert.True(on.Peak > 450);
        Assert.InRange(on.Live, 350, 480);
        Assert.InRange(offSmall.Peak, off.Peak * 0.75, off.Peak * 1.25);
        Assert.InRange(onSmall.Live, on.Live * 0.2, on.Live * 0.3);
        Assert.InRange(list.Peak, on.Peak * 0.75, on.Peak * 1.25);
    }
}
