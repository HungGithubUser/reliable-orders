using System.Diagnostics;
using Xunit.Abstractions;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

public class OutboxStop(ITestOutputHelper output)
{
    [Fact] public void Published_file() => Run("old", "none", "stop", "db");
    [Fact] public void Only_mark_and_commit() => Run("marks", "stop");
    [Fact] public void Fixed_file() => Run("new", "none", "stop", "db");
    [Fact] public void Fixed_file_commit() => Run("new", "commit");

    void Run(params string[] args)
    {
        var lab = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../.."));
        var start = new ProcessStartInfo("bash", [$"{lab}/stop.sh", .. args]) { RedirectStandardOutput = true, RedirectStandardError = true, WorkingDirectory = lab };
        using var process = Process.Start(start)!;
        var errors = process.StandardError.ReadToEndAsync();
        var reading = process.StandardOutput.ReadToEndAsync();
        if (!process.WaitForExit(TimeSpan.FromMinutes(14))) process.Kill(entireProcessTree: true);
        output.WriteLine(reading.Result + errors.Result);
        Assert.Contains("ALL AS EXPECTED", reading.Result);
        Assert.DoesNotContain("NOT ", reading.Result);
    }
}
