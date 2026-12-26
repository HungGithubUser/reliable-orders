using System.Diagnostics;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

public class TwoApprovalsAtOnce(ITestOutputHelper output)
{
    [Fact]
    public async Task Count()
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await pg.StartAsync();
        var info = new ProcessStartInfo("dotnet", [Path.Combine(AppContext.BaseDirectory, "App.dll"), "run", "250", "4", "3b=L,K,C,KC"]) { RedirectStandardOutput = true, RedirectStandardError = true };
        info.Environment["PG"] = pg.GetConnectionString();
        using var p = Process.Start(info)!;
        var err = p.StandardError.ReadToEndAsync();
        while (await p.StandardOutput.ReadLineAsync() is { } line) output.WriteLine(line);
        await p.WaitForExitAsync();
        output.WriteLine("STDERR " + await err);
        Assert.Equal(0, p.ExitCode);
    }
}
