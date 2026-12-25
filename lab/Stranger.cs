using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

/// Runs one script and shows what it printed. The scripts report; they do not fail by themselves.
public class Stranger(ITestOutputHelper output)
{
    [Fact] public Task RootReadme() => Run("root.sh");
    [Fact] public Task SecondReadme() => Run("second.sh");
    [Fact] public Task OneAtATime() => Run("single.sh");
    [Fact] public Task WatchRoot() => Run("watch.sh . emails/test.json answers/test-run-3.json");
    [Fact] public Task WatchSecond() => Run("watch.sh v2 emails/test-2.json answers/test-2-run-2.json");

    private async Task Run(string script)
    {
        var folder = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", ".."));
        var log = Path.GetTempFileName();
        using var process = Process.Start(new ProcessStartInfo("bash", ["-c", $"cd '{folder}' && timeout -k 5 2400 bash ./{script} > '{log}' 2>&1 < /dev/null"]))!;
        await process.WaitForExitAsync();
        foreach (var line in File.ReadAllLines(log)) output.WriteLine(line);
        Assert.Equal(0, process.ExitCode);
    }
}
