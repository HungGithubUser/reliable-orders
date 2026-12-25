using System.Diagnostics;
[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace SourceClaims;

static class Sh
{
    // Runs a command with a time limit and returns its standard output.
    public static async Task<string> Run(int seconds, string file, params string[] args)
    {
        using var p = Process.Start(new ProcessStartInfo(file, args) { RedirectStandardOutput = true, RedirectStandardError = true })!;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(seconds));
        try
        {
            var o = p.StandardOutput.ReadToEndAsync(cts.Token); var e = p.StandardError.ReadToEndAsync(cts.Token);
            await p.WaitForExitAsync(cts.Token);
            if (p.ExitCode != 0) throw new Exception($"{file} {string.Join(' ', args)}: exit {p.ExitCode}: {await e}");
            return (await o).Trim();
        }
        catch (OperationCanceledException) { p.Kill(true); throw new TimeoutException($"{file} {string.Join(' ', args)}"); }
    }

    public static async Task<bool> Until(Func<bool> done, double seconds)
    {
        var sw = Stopwatch.StartNew();
        while (!done()) { if (sw.Elapsed.TotalSeconds > seconds) return false; await Task.Delay(25); }
        return true;
    }
}
