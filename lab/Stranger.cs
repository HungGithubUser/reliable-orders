using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

/// Runs one script and shows what it printed. The scripts report; they do not fail by themselves.
public class Stranger(ITestOutputHelper output)
{
    [Fact] public Task Readme() => Run("readme.sh");
    [Fact] public Task Probes() => Run("probes.sh");

    private async Task Run(string script)
    {
        var folder = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", ".."));
        var log = Path.GetTempFileName();
        using var process = Process.Start(new ProcessStartInfo("bash", ["-c", $"timeout -k 5 1140 bash '{folder}/{script}' '{folder}' > '{log}' 2>&1 < /dev/null"]))!;
        await process.WaitForExitAsync();
        foreach (var line in File.ReadAllLines(log)) output.WriteLine(line);
        Assert.Equal(0, process.ExitCode);
    }
}
