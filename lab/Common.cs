using System.Collections.Concurrent; using System.Diagnostics; using System.Net; using System.Net.Sockets;
using Testcontainers.RabbitMq; using Xunit; using Xunit.Abstractions;
[assembly: CollectionBehavior(DisableTestParallelization = true)]
public sealed class Broker : IAsyncDisposable
{
    public RabbitMqContainer C = null!; public Proxy P = null!;
    public string Host => C.Hostname; public int Port => C.GetMappedPublicPort(5672);
    public static async Task<Broker> Start(string version)
    {
        var b = new Broker { C = new RabbitMqBuilder().WithImage("rabbitmq:" + version).WithUsername("lab").WithPassword("lab").Build() };
        await b.C.StartAsync(); b.P = new Proxy(b.Host, b.Port); return b;
    }
    public RabbitMQ.Client.ConnectionFactory F(bool proxy = false) => new() { HostName = proxy ? "127.0.0.1" : Host, Port = proxy ? P.Port : Port, UserName = "lab", Password = "lab" };
    public async ValueTask DisposeAsync() { P.Dispose(); await C.DisposeAsync(); }
}
public sealed class Proxy : IDisposable
{
    readonly TcpListener l = new(IPAddress.Loopback, 0); readonly ConcurrentBag<TcpClient> all = []; volatile bool open = true; readonly string host; readonly int port;
    public int Port => ((IPEndPoint)l.LocalEndpoint).Port;
    public Proxy(string h, int p) { host = h; port = p; l.Start(); _ = Loop(); }
    async Task Loop() { while (true) { TcpClient a; try { a = await l.AcceptTcpClientAsync(); } catch { return; } if (!open) { a.Close(); continue; } var b = new TcpClient(); await b.ConnectAsync(host, port); all.Add(a); all.Add(b); _ = Pump(a, b); _ = Pump(b, a); } }
    static async Task Pump(TcpClient x, TcpClient y) { try { await x.GetStream().CopyToAsync(y.GetStream()); } catch { } x.Close(); y.Close(); }
    public void Cut() { open = false; foreach (var c in all) c.Close(); }
    public void Open() => open = true;
    public void Dispose() { l.Stop(); foreach (var c in all) c.Close(); }
}
public sealed class Log(ITestOutputHelper o)
{
    readonly Stopwatch sw = Stopwatch.StartNew(); readonly object g = new(); public double T => sw.Elapsed.TotalSeconds;
    public void L(string s) { lock (g) try { o.WriteLine($"{T,6:0.0} {s}"); } catch { } }
    public void Res(string s) { lock (g) o.WriteLine("RES " + s); }
}
