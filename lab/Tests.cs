using System.Diagnostics;
using Xunit;
using Xunit.Abstractions;

// Starts run.sh, which does the whole experiment with psql against a throwaway PostgreSQL container.
public class PgGuardRead(ITestOutputHelper output)
{
    [Fact] public void Read15() => Run("15");
    [Fact] public void Read17() => Run("17");
    [Fact] public void Read19() => Run("19");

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
