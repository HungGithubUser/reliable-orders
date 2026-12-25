using System.Diagnostics;
using System.Runtime.CompilerServices;
using Xunit;
using Xunit.Abstractions;

public class SnapshotLab(ITestOutputHelper log)
{
    [Fact]
    public void Snapshot_is_read_only_and_safe()
    {
        var p = Process.Start(new ProcessStartInfo("bash", $"\"{Path.Combine(Here(), "all.sh")}\"") { RedirectStandardOutput = true })!;
        var text = p.StandardOutput.ReadToEnd();
        p.WaitForExit();
        log.WriteLine(text);
        Assert.Equal(0, p.ExitCode);
    }

    static string Here([CallerFilePath] string f = "") => Path.GetDirectoryName(f)!;
}
