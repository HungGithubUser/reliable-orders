using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

// Only a way to start the shell scripts with "dotnet test" on a clean machine. The results are the LAB and CHECK lines in the output.
public class Sessions(ITestOutputHelper output)
{
    [Fact] public void Readme() => Run("lab-readme.sh");
    [Fact] public void Checks() => Run("lab-checks.sh");

    private void Run(string script)
    {
        var root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", ".."));
        using var bash = Process.Start(new ProcessStartInfo("bash", ["-c", $"bash {script} 2>&1"]) { WorkingDirectory = root, RedirectStandardOutput = true })!;
        while (bash.StandardOutput.ReadLine() is { } line) output.WriteLine(line);
        bash.WaitForExit();
        Assert.Equal(0, bash.ExitCode);
    }
}
