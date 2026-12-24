using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using RabbitMQ.Client;

namespace RabbitMqConfirms.Tests;

// Stands between the client under test and the broker, so that a test can break exactly one connection attempt.
// Also compiled into MassTransitOutbox.Tests.
public sealed class ReconnectProxy : IDisposable
{
    readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    readonly ConcurrentQueue<TcpClient> _sockets = new();
    readonly string _brokerHost;
    readonly int _brokerPort;
    int _accepted, _unanswered;
    volatile bool _ignoreNext;

    public ReconnectProxy(string brokerHost, int brokerPort)
    {
        (_brokerHost, _brokerPort) = (brokerHost, brokerPort);
        _listener.Start();
        _ = AcceptAsync();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;
    public int Accepted => _accepted;      // connections the client opened
    public int Unanswered => _unanswered;  // of those, the ones that never got a byte back

    // Closes every connection. The next one is accepted and stays open, but nothing answers it. All later ones work normally.
    public void CutAndLeaveNextUnanswered()
    {
        _ignoreNext = true;
        while (_sockets.TryDequeue(out var socket)) socket.Dispose();
    }

    async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync();
                Interlocked.Increment(ref _accepted);
                _sockets.Enqueue(client);
                if (_ignoreNext)
                {
                    _ignoreNext = false;
                    Interlocked.Increment(ref _unanswered);
                    continue;
                }
                _ = ForwardAsync(client);
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException) { }  // the test is over
    }

    async Task ForwardAsync(TcpClient client)
    {
        using var broker = new TcpClient();
        using (client)
        {
            try
            {
                await broker.ConnectAsync(_brokerHost, _brokerPort);
                _sockets.Enqueue(broker);
                await Task.WhenAny(client.GetStream().CopyToAsync(broker.GetStream()), broker.GetStream().CopyToAsync(client.GetStream()));
            }
            catch (Exception e) when (e is SocketException or IOException or ObjectDisposedException or InvalidOperationException) { }
        }
    }

    public void Dispose()
    {
        _listener.Dispose();
        while (_sockets.TryDequeue(out var socket)) socket.Dispose();
    }
}

public static class RabbitMqClientVersion
{
    public static readonly Version Current = Version.Parse(
        typeof(IConnection).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion.Split('+', '-')[0]);

    // Since 7.3.0 a connection attempt also gives up when the broker accepts it and then says nothing:
    // https://github.com/rabbitmq/rabbitmq-dotnet-client/pull/2104
    public static readonly bool GivesUpOnUnansweredConnection = Current >= new Version(7, 3, 0);
}
