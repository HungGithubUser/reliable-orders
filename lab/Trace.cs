using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;

// Keeps Npgsql's own log lines about opening and breaking connections, with a time, so a bad run shows what happened inside Open.
sealed class Trace : ILoggerFactory, ILogger
{
    public static readonly ConcurrentQueue<(long T, string Text)> Lines = new();
    public ILogger CreateLogger(string c) => this;
    public void AddProvider(ILoggerProvider p) { }
    public void Dispose() { }
    public IDisposable? BeginScope<T>(T s) where T : notnull => null;
    public bool IsEnabled(LogLevel l) => true;
    public void Log<T>(LogLevel l, EventId id, T state, Exception? e, Func<T, Exception?, string> f)
    {
        var m = f(state, e);
        if (!(m.Contains("physical connection") || m.Contains("Socket connected") || m.Contains("reaking") || m.Contains("retrying"))) return;
        var s = "";
        for (var x = e; x != null; x = x.InnerException) s += " <- " + x.GetType().Name + ": " + x.Message.Split('\n')[0];
        Lines.Enqueue((Stopwatch.GetTimestamp(), m.Split(" (")[0].Split('\n')[0] + s));
    }
}
