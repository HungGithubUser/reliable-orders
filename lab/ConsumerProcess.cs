using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;

namespace KafkaFlowConsumer.Tests;

public sealed record HandlerEvent(DateTime At, bool Done, int Partition, long Offset);

/// <summary>Program.cs in a process of its own, and what it printed.</summary>
public sealed class ConsumerProcess : IDisposable
{
    readonly Process _process;
    readonly ConcurrentQueue<HandlerEvent> _events = new();
    readonly ConcurrentQueue<string> _log = new();

    public bool Killed { get; private set; }
    public HandlerEvent[] Events => [.. _events];
    public string Log => string.Join(Environment.NewLine, _log.TakeLast(40));

    public ConsumerProcess(string bootstrap, string topic, string group, ConsumerSettings settings)
    {
        _process = Process.Start(new ProcessStartInfo("dotnet",
            ["exec", typeof(Program).Assembly.Location, bootstrap, topic, group, JsonSerializer.Serialize(settings)])
        {
            RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false
        })!;
        _process.OutputDataReceived += (_, e) =>
        {
            if (e.Data?.Split(' ') is ["start" or "done", var partition, var offset])
                _events.Enqueue(new(DateTime.UtcNow, e.Data.StartsWith("done"), int.Parse(partition), long.Parse(offset)));
            else if (e.Data is not null) _log.Enqueue(e.Data);
        };
        _process.ErrorDataReceived += (_, e) => { if (e.Data is not null) _log.Enqueue(e.Data); };
        _process.BeginOutputReadLine();
        _process.BeginErrorReadLine();
    }

    /// <summary>SIGKILL on Linux: no shutdown code runs. Returns when everything the process printed has been read.</summary>
    public void Kill()
    {
        Killed = true;
        _process.Kill();
        _process.WaitForExit();
    }

    public void Dispose()
    {
        if (!_process.HasExited) _process.Kill();
        _process.Dispose();
    }
}
