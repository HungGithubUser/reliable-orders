using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;
using Xunit.Abstractions;

namespace Wolverine.Tests;

public sealed record PoolWork(int Number);
public sealed record PoolWorkDone(int Number);
public sealed record PoolQuery(int Number);

// Where the handler of PoolQuery gets its connection.
public sealed class HandlerConnections(Func<ValueTask<NpgsqlConnection>> open)
{
    public ValueTask<NpgsqlConnection> OpenAsync() => open();
}

// Not named "...Handler", so that the hosts of the other tests do not find it. The hosts below include it by type.
public static class PoolWorkConsumer
{
    public static int Handled;
    public static readonly TimeSpan QueryTime = TimeSpan.FromSeconds(6);

    // No work of its own: then the inbox and the outbox decide the speed, the hardest case for a small pool.
    public static PoolWorkDone Handle(PoolWork message)
    {
        Interlocked.Increment(ref Handled);
        return new PoolWorkDone(message.Number);
    }

    public static async Task Handle(PoolQuery message, HandlerConnections connections)
    {
        await using var connection = await connections.OpenAsync();
        await Task.Delay(QueryTime);  // a slow query or a long transaction: the connection is in use all this time
        Interlocked.Increment(ref Handled);
    }
}

// How small can Maximum Pool Size be for Wolverine's durable inbox and outbox?
//  1. Five replicas work through a backlog, and the handler does not use the database. Each replica has its own login, so
//     PostgreSQL can count its connections. The messages per second are printed, not checked: everything shares one machine.
//  2. The handler does use the database, and keeps a connection for 6 s. It matters whether it shares Wolverine's pool.
public sealed class WolverineConnectionPoolTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Replicas = 5;
    const int Backlog = 150_000;

    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
    readonly PoolErrors _errors = new();

    public Task InitializeAsync()
    {
        PoolWorkConsumer.Handled = 0;
        return Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
    }

    public async Task DisposeAsync() { await _postgres.DisposeAsync(); await _rabbit.DisposeAsync(); }

    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    [InlineData(20)]
    public async Task Five_replicas_with_a_backlog(int poolSize)
    {
        await PublishAsync(Enumerable.Range(0, Backlog).Select(i => new PoolWork(i)));

        var hosts = new List<IHost>();
        for (var i = 1; i <= Replicas; i++)
        {
            var postgres = await LoginAsync($"replica{i}", poolSize);
            hosts.Add(await StartAsync(o =>
            {
                o.PersistMessagesWithPostgresql(postgres);
                o.ListenToRabbitQueue("pool-work").UseDurableInbox();
                o.PublishMessage<PoolWorkDone>().ToRabbitQueue("pool-done").UseDurableOutbox();
            }));
        }
        await Task.Delay(TimeSpan.FromSeconds(8));  // warm-up

        var before = Volatile.Read(ref PoolWorkConsumer.Handled);
        var clock = Stopwatch.StartNew();
        var sessions = await WatchSessionsAsync(TimeSpan.FromSeconds(20));
        var handled = Volatile.Read(ref PoolWorkConsumer.Handled) - before;
        var perSecond = handled / clock.Elapsed.TotalSeconds;

        output.WriteLine($"Wolverine {typeof(IMessageBus).Assembly.GetName().Version}, Npgsql {typeof(NpgsqlConnection).Assembly.GetName().Version}, {Environment.ProcessorCount} cores");
        output.WriteLine($"pool {poolSize}: {perSecond:0} messages/s, backlog left {Backlog - before - handled} of {Backlog}");
        output.WriteLine($"peak connections: {string.Join(", ", sessions.OrderBy(x => x.Key).Select(x => $"{x.Key} {x.Value.All} (lock {x.Value.Lock})"))}");
        output.WriteLine(_errors.ToString());
        await StopAsync(hosts);

        Assert.True(handled > 0, "nothing was handled in the measured time");
        Assert.Equal(Replicas, sessions.Count);
        Assert.All(sessions.Values, s => Assert.InRange(s.All, 2, poolSize));
        Assert.All(sessions.Values, s => Assert.Equal(1, s.Lock));  // every replica keeps one, not only the leader
        Assert.Equal(0, _errors.PoolExhausted);
    }

    public enum HandlerPool { SharedWithWolverine, ItsOwn }

    // At most 4 handlers run at the same time. Timeout=3 (Npgsql's default is 15 s) keeps the test short.
    [Theory]
    [InlineData(4, HandlerPool.SharedWithWolverine)]
    [InlineData(20, HandlerPool.SharedWithWolverine)]
    [InlineData(4, HandlerPool.ItsOwn)]
    public async Task Handler_keeps_a_connection_for_6_seconds(int poolSize, HandlerPool handlerPool)
    {
        const int messages = 12;
        await PublishAsync(Enumerable.Range(0, messages).Select(i => new PoolQuery(i)));

        var postgres = await LoginAsync("replica1", poolSize) + ";Timeout=3";
        await using var shared = NpgsqlDataSource.Create(postgres);
        var connections = new HandlerConnections(async () =>
        {
            if (handlerPool == HandlerPool.SharedWithWolverine) return await shared.OpenConnectionAsync();
            var connection = new NpgsqlConnection(postgres);  // same connection string, but not the pool of the data source
            await connection.OpenAsync();
            return connection;
        });
        var host = await StartAsync(o =>
        {
            o.PersistMessagesWithPostgresql(shared);
            o.Services.AddSingleton(connections);
            o.ListenToRabbitQueue("pool-query").UseDurableInbox().MaximumParallelMessages(4);
        });
        var sessions = await WatchSessionsAsync(TimeSpan.FromSeconds(35));

        var peak = sessions["replica1"].All;
        output.WriteLine($"pool {poolSize}, handler pool {handlerPool}: peak {peak} connections, handled {PoolWorkConsumer.Handled} of {messages}");
        output.WriteLine(_errors.ToString());
        await StopAsync([host]);

        if (handlerPool == HandlerPool.SharedWithWolverine && poolSize == 4)
        {
            Assert.True(_errors.PoolExhausted > 0, "expected: the connection pool has been exhausted");
            Assert.Equal(4, peak);
        }
        else
        {
            Assert.Equal(0, _errors.PoolExhausted);
            Assert.Equal(messages, PoolWorkConsumer.Handled);
            Assert.True(peak > 4, $"{peak} connections");  // with two pools of 4, one process has more than 4
        }
    }

    async Task<IHost> StartAsync(Action<WolverineOptions> configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(_errors);
        builder.UseWolverine(o =>
        {
            o.ApplicationAssembly = typeof(PoolWorkConsumer).Assembly;
            o.ServiceName = "pool";
            o.UseRuntimeCompilation();
            o.Discovery.IncludeType(typeof(PoolWorkConsumer));
            o.UseRabbitMq(new Uri(_rabbit.GetConnectionString())).AutoProvision();
            configure(o);
        });
        var host = builder.Build();
        await host.StartAsync();
        return host;
    }

    static async Task StopAsync(IEnumerable<IHost> hosts)
    {
        await Task.WhenAll(hosts.Select(h => h.StopAsync()));
        foreach (var host in hosts) host.Dispose();
    }

    // Fills the queue from a host without a database, before the replicas start.
    async Task PublishAsync<T>(IEnumerable<T> messages) where T : class
    {
        var publisher = await StartAsync(o =>
        {
            o.PublishMessage<PoolWork>().ToRabbitQueue("pool-work").SendInline();
            o.PublishMessage<PoolQuery>().ToRabbitQueue("pool-query").SendInline();
        });
        await Parallel.ForEachAsync(messages, new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (message, _) => await publisher.MessageBus().PublishAsync(message));
        await StopAsync([publisher]);
    }

    async Task<string> LoginAsync(string name, int poolSize)
    {
        await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand($"create role {name} superuser login password 'pw'", connection);
        await command.ExecuteNonQueryAsync();
        return new NpgsqlConnectionStringBuilder(_postgres.GetConnectionString()) { Username = name, Password = "pw", MaxPoolSize = poolSize }.ToString();
    }

    // The highest number of connections per login, and how many of them are Wolverine's advisory lock session. Only client
    // backends: the parallel workers of a large count(*) are in pg_stat_activity too, with the same login.
    async Task<Dictionary<string, (long All, long Lock)>> WatchSessionsAsync(TimeSpan time)
    {
        var peak = new Dictionary<string, (long All, long Lock)>();
        await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
        await connection.OpenAsync();
        for (var clock = Stopwatch.StartNew(); clock.Elapsed < time; await Task.Delay(200))
        {
            await using var command = new NpgsqlCommand(
                "select usename::text, count(*), count(*) filter (where application_name like 'wolverine-advisory-lock%') " +
                "from pg_stat_activity where usename like 'replica%' and backend_type = 'client backend' group by 1", connection);
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var old = peak.GetValueOrDefault(reader.GetString(0));
                peak[reader.GetString(0)] = (Math.Max(old.All, reader.GetInt64(1)), Math.Max(old.Lock, reader.GetInt64(2)));
            }
        }
        return peak;
    }

    // Counts log entries with an exception, and those where Npgsql had no free connection in time.
    sealed class PoolErrors : ILoggerProvider, ILogger
    {
        readonly ConcurrentDictionary<string, int> _entries = new();
        public int PoolExhausted;

        public ILogger CreateLogger(string categoryName) => this;
        public void Dispose() { }
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel is >= LogLevel.Warning and < LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (exception is null) return;
            if (exception.ToString().Contains("pool has been exhausted")) Interlocked.Increment(ref PoolExhausted);
            _entries.AddOrUpdate($"{Shop.Short(formatter(state, exception))} -> {Shop.Short(exception.Message)}", 1, (_, n) => n + 1);
        }

        public override string ToString() => $"log entries with an exception: {_entries.Values.Sum()}, pool exhausted: {PoolExhausted}" +
            string.Concat(_entries.OrderByDescending(e => e.Value).Take(8).Select(e => $"\n  {e.Value}x {e.Key}"));
    }
}
