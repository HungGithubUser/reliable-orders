using System.Diagnostics;
using System.Text;
using Xunit;
using Xunit.Abstractions;

// Only a wrapper: runs run.sh and prints what it printed.
public class FirstWeek(ITestOutputHelper output)
{
    [Fact]
    public void Checks()
    {
        var folder = AppContext.BaseDirectory;
        while (!File.Exists(Path.Combine(folder, "run.sh"))) folder = Path.GetDirectoryName(folder.TrimEnd('/'))!;
        var start = new ProcessStartInfo("bash", "run.sh") { WorkingDirectory = folder, RedirectStandardOutput = true };
        foreach (var name in new[] { "MSBuildSDKsPath", "MSBuildExtensionsPath", "MSBuildLoadMicrosoftTargetsReadOnly", "MSBUILD_EXE_PATH", "MSBuildEnableWorkloadResolver" })
            start.Environment.Remove(name);
        var text = new StringBuilder();
        using var process = Process.Start(start)!;
        process.OutputDataReceived += (_, line) => { if (line.Data != null) lock (text) text.AppendLine(line.Data); };
        process.BeginOutputReadLine();
        var ended = process.WaitForExit(TimeSpan.FromMinutes(40));
        if (!ended) process.Kill(true);
        Thread.Sleep(500);
        lock (text) output.WriteLine(text.ToString());
        Assert.True(ended, "time limit");
        Assert.Equal(0, process.ExitCode);
    }
}
