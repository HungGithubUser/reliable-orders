using System.Diagnostics;
using System.Runtime.CompilerServices;
using Xunit.Abstractions;
namespace EfConcurrency.Tests;

public static class Lab
{
    public static long Started = Stopwatch.GetTimestamp();
    [ModuleInitializer]
    internal static void Start()
    {
        AppDomain.CurrentDomain.FirstChanceException += (_, e) => { if (e.Exception is Npgsql.NpgsqlException or TimeoutException or InvalidOperationException) Console.WriteLine($"first> {Stopwatch.GetElapsedTime(Started).TotalSeconds:F1} s {e.Exception.GetType().Name}: {e.Exception.Message}"); };
        var done = false;
        new Thread(() =>
        {
            while (true)
            {
                Thread.Sleep(1000);
                var s = Stopwatch.GetElapsedTime(Volatile.Read(ref Started)).TotalSeconds;
                if (s is > 3 and < 40) Console.WriteLine($"pool> {s:F0} s, {ThreadPool.ThreadCount} threads, {ThreadPool.PendingWorkItemCount} waiting");
                if (done || s < 90) continue;
                done = true;
                var dir = AppContext.BaseDirectory;
                using var p = Process.Start(new ProcessStartInfo("bash", [Path.Combine(dir, "hang.sh"), Environment.ProcessId.ToString(), Path.GetFullPath(Path.Combine(dir, "../../../tools"))]) { RedirectStandardOutput = true, RedirectStandardError = true })!;
                p.ErrorDataReceived += (_, e) => Console.WriteLine("hang> " + e.Data);
                p.BeginErrorReadLine();
                while (p.StandardOutput.ReadLine() is { } line) Console.WriteLine("hang> " + line);
            }
        }) { IsBackground = true }.Start();
    }
}

public sealed class LostLoop(ITestOutputHelper output)
{
    /// <summary>workers = 0: the pool as it is. Otherwise the pool may not grow past that number, as when it grows too slowly.</summary>
    static async Task One(ITestOutputHelper output, int workers)
    {
        if (workers > 0) { ThreadPool.SetMinThreads(4, 4); ThreadPool.SetMaxThreads(workers, 1000); }
        var t = new LostUpdateTests(output);
        await t.InitializeAsync();
        Volatile.Write(ref Lab.Started, Stopwatch.GetTimestamp());
        await t.Without_a_concurrency_token_read_modify_write_loses_updates();
        Console.WriteLine($"took> {Stopwatch.GetElapsedTime(Lab.Started).TotalSeconds:F1} s");
        await t.DisposeAsync();
    }
    [Theory, MemberData(nameof(Many))]
    public Task Natural(int i) { _ = i; return One(output, 0); }
    public static IEnumerable<object[]> Many => Enumerable.Range(1, 60).Select(i => new object[] { i });
    [Fact] public Task Held_at_12_threads() => One(output, 12);
}
