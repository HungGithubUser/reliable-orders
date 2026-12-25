using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Xunit.Abstractions;
[assembly: Xunit.CollectionBehavior(DisableTestParallelization = true)]
public abstract class Base(ITestOutputHelper o)
{
    protected IContainer C = null!;
    protected void Log(string s) => o.WriteLine(s);
    protected async Task<string> Sh(string cmd, bool log = true)
    {
        var r = await C.ExecAsync(["sh", "-c", cmd]);
        var s = (r.Stdout + (r.Stderr.Length > 0 ? "\n[stderr] " + r.Stderr : "")).Trim();
        if (log) Log($"$ {cmd}\n{s}\n[exit {r.ExitCode}]");
        return s;
    }
}
