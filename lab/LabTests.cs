using Xunit;
using Xunit.Abstractions;

public class LabTests(ITestOutputHelper output)
{
    void Run(params string[] args)
    {
        var w = new StringWriter(); var old = Console.Out; Console.SetOut(TextWriter.Synchronized(w));
        try { typeof(Proxy).Assembly.EntryPoint!.Invoke(null, [args]); }
        finally { Console.SetOut(old); output.WriteLine(w.ToString()); }
    }
    static readonly string Runs = Environment.GetEnvironmentVariable("RUNS") ?? "60";
    [Fact] public void Every100ms() => Run("restart", "gap100", Runs, "1", "100");
    [Fact] public void Dense5ms() => Run("restart", "gap5", Runs, "1", "5");
    [Fact] public void NoGss5ms() => Run("restart", "gap5gss", Runs, "1", "5", "GSS Encryption Mode=Disable");
    [Fact] public void Gap20ms() => Run("restart", "gap20", Runs, "1", "20");
    [Fact] public void ProxyDrop() => Run("proxy", "proxy");
}
