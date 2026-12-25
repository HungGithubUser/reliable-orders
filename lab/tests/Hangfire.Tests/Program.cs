using Microsoft.Extensions.Hosting;

namespace Hangfire.Tests;

// The crash test runs this assembly as a child process:
// "dotnet Hangfire.Tests.dll crash-worker <postgres> <schema> <sliding> <invisibility seconds>".
// It starts a Hangfire server named "A" with one worker, prints "ready" and waits to be killed (SIGKILL) while it runs
// the test's job. The test runner (testhost) never calls Main.
public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 5 || args[0] != "crash-worker") return 0;
        var (pg, schema, sliding, seconds) = (args[1], args[2], bool.Parse(args[3]), int.Parse(args[4]));

        var storage = Jobs.Storage(pg, schema, TimeSpan.FromSeconds(seconds), sliding);
        using var host = Jobs.BuildHost(pg, storage, "A");
        await host.StartAsync();
        Console.WriteLine("ready");

        await Task.Delay(Timeout.Infinite);  // killed by the test
        return 0;
    }
}
