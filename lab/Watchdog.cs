using System.Diagnostics;
using System.Runtime.CompilerServices;
using Npgsql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

/// <summary>Lab only: reports from inside a test process that has stopped.</summary>
public static class Watchdog
{
    static long _last = Stopwatch.GetTimestamp();
    static volatile bool _loop;
    static int _done;
    public static void Beat() { _loop = true; Volatile.Write(ref _last, Stopwatch.GetTimestamp()); }
    public static void EndLoop() => _loop = false;

    [ModuleInitializer]
    internal static void Start()
    {
        var process = Stopwatch.StartNew();
        new Thread(() =>
        {
            while (true)
            {
                Thread.Sleep(1000);
                var stuck = _loop ? Stopwatch.GetElapsedTime(Volatile.Read(ref _last)).TotalSeconds > 60 : process.Elapsed.TotalSeconds > 390;
                if (!stuck || Interlocked.Exchange(ref _done, 1) == 1) continue;
                var dir = AppContext.BaseDirectory;
                var tools = Path.GetFullPath(Path.Combine(dir, "../../../tools"));
                using var p = Process.Start(new ProcessStartInfo("bash", [Path.Combine(dir, "hang.sh"), Environment.ProcessId.ToString(), tools]) { RedirectStandardOutput = true, RedirectStandardError = true })!;
                p.ErrorDataReceived += (_, e) => Console.WriteLine("hang> " + e.Data);
                p.BeginErrorReadLine();
                while (p.StandardOutput.ReadLine() is { } line) Console.WriteLine("hang> " + line);
            }
        }) { IsBackground = true }.Start();
    }
}

/// <summary>Lab only: the steps before the first restart, on a new container each time.</summary>
public sealed class FirstStepsLoop(ITestOutputHelper output)
{
    [Fact]
    public async Task Loop()
    {
        for (var i = 1; i <= 80; i++)
        {
            Watchdog.Beat();
            var sw = Stopwatch.StartNew();
            var fx = new PostgresRestartFixture();
            await fx.InitializeAsync();
            var ready = sw.Elapsed.TotalSeconds;
            Console.WriteLine($"loop> {i} created {ready:F1}");
            await new PostgresRestartPoolTests(fx, output).EF_Core_after_a_restart(true);
            Console.WriteLine($"loop> {i} tested {sw.Elapsed.TotalSeconds:F1}");
            await fx.DisposeAsync();
        }
        Watchdog.EndLoop();
    }
}
