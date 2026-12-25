using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

// Only a way to start the shell scripts with "dotnet test". The results are the CHECK lines in the output.
public class Sessions(ITestOutputHelper output)
{
    [Fact] public void GroupA() => Run("a");
    [Fact] public void GroupB() => Run("b");

    private void Run(string group)
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", ".."));
        using var bash = Process.Start(new ProcessStartInfo("bash", ["-c", $"bash handover/test/sessions.sh {group} 2>&1"]) { WorkingDirectory = root, RedirectStandardOutput = true })!;
        while (bash.StandardOutput.ReadLine() is { } line) output.WriteLine(line);
        bash.WaitForExit();
        Assert.Equal(0, bash.ExitCode);
    }
}
