using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

// Starts run.sh, which plants holes in a throwaway PostgreSQL container and lets the two scripts look for them.
public class PgAgentAccess(ITestOutputHelper output)
{
    [Fact] public void Pg15() => Run("15");
    [Fact] public void Pg17() => Run("17");
    [Fact] public void Pg19() => Run("19");

    private void Run(string version)
    {
        var dir = AppContext.BaseDirectory;
        while (!File.Exists(Path.Combine(dir, "run.sh")))
            dir = Path.GetDirectoryName(dir.TrimEnd('/')) ?? throw new InvalidOperationException("run.sh not found");
        var psi = new ProcessStartInfo("bash") { WorkingDirectory = dir, RedirectStandardOutput = true, RedirectStandardError = true };
        psi.ArgumentList.Add("run.sh");
        psi.ArgumentList.Add(version);
        using var p = Process.Start(psi)!;
        var gate = new object();
        p.OutputDataReceived += (_, e) => { if (e.Data != null) lock (gate) output.WriteLine(e.Data); };
        p.ErrorDataReceived += (_, e) => { if (e.Data != null) lock (gate) output.WriteLine("STDERR|" + e.Data); };
        p.BeginOutputReadLine();
        p.BeginErrorReadLine();
        p.WaitForExit();
        Assert.Equal(0, p.ExitCode);
    }
}
