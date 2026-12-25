using System.Collections.Concurrent;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using DotNet.Testcontainers.Containers;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NewService;
using Npgsql;
using OldService;
using Shop;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit.Abstractions;

namespace MassTransitSwitch.Tests;

/// <summary>
/// Starts RabbitMQ and PostgreSQL, lets a MassTransit 8.5.13 service work, and stops it with work left behind:
/// 3 messages in the queue, a second copy of a message it already handled, 3 rows in OutboxMessage, 1 message waiting
/// for its delayed redelivery and 1 message in _error.
/// The checks use the commands that you would type on the day itself: psql, rabbitmqctl and curl.
/// </summary>
public abstract class SwitchTestBase(ITestOutputHelper output) : IAsyncLifetime
{
    const string DelayedExchangePlugin = "rabbitmq_delayed_message_exchange-4.1.0.ez";
    const string DelayedExchangePluginSha256 = "567f876378e70af9d949de4066bbb2fc30162b46bcbc9efe2430076b172e4a87";
    static readonly TimeSpan RedeliveryDelay = TimeSpan.FromSeconds(45);   // longer than the rest of the setup takes on a busy machine

    PostgreSqlContainer _postgres = null!;
    RabbitMqContainer _rabbitMq = null!;

    // MassTransit keeps the logger factory of the last host in a static field, so stopped hosts are disposed at the end.
    readonly List<IHost> _oldHosts = [];

    protected readonly Guid Done = Guid.NewGuid(), Delayed = Guid.NewGuid(), Error = Guid.NewGuid();
    protected readonly List<Guid> Queued = [], Outbox = [];
    protected readonly Logs Logs = new();

    protected IHost OldService(bool consume, bool sendOutbox)
    {
        var host = V8.Build(_postgres.GetConnectionString(), _rabbitMq.GetConnectionString(), consume, sendOutbox, RedeliveryDelay, Logs);
        _oldHosts.Add(host);
        return host;
    }

    protected IHost NewService(Setup setup) =>
        WolverineHost.Build(_postgres.GetConnectionString(), _rabbitMq.GetConnectionString(), setup, Logs);

    public async Task InitializeAsync()
    {
        using var http = new HttpClient();
        var plugin = await http.GetByteArrayAsync($"https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v4.1.0/{DelayedExchangePlugin}");
        Assert.Equal(DelayedExchangePluginSha256, Convert.ToHexStringLower(SHA256.HashData(plugin)));

        _rabbitMq = new RabbitMqBuilder("rabbitmq:4.1-management-alpine")
            .WithPortBinding(15672, true)
            .WithResourceMapping(plugin, $"/opt/rabbitmq/plugins/{DelayedExchangePlugin}")
            .WithResourceMapping("[rabbitmq_management,rabbitmq_shovel,rabbitmq_delayed_message_exchange]."u8.ToArray(), "/etc/rabbitmq/enabled_plugins")
            .Build();
        _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await Task.WhenAll(_rabbitMq.StartAsync(), _postgres.StartAsync());

        await LeaveWorkBehindAsync();
    }

    public async Task DisposeAsync()
    {
        foreach (var host in _oldHosts) host.Dispose();
        await _rabbitMq.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    async Task LeaveWorkBehindAsync()
    {
        var doneMessageId = Guid.NewGuid();
        OrderPlacedV8.Bug = true;

        var old = OldService(consume: true, sendOutbox: false);
        using (var scope = old.Services.CreateScope())
            await scope.ServiceProvider.GetRequiredService<OrdersDb>().Database.EnsureCreatedAsync();
        await old.StartAsync();
        var bus = old.Services.GetRequiredService<IBus>();
        await bus.Publish(new OrderPlaced(Done, "done"), context => context.MessageId = doneMessageId);
        await bus.Publish(new OrderPlaced(Error, "error"));
        await UntilAsync("one handled and one in _error", async () => await TimesHandledAsync(Done) == 1 && await QueueAsync("orders_error") == 1);

        // The order and its event are saved in one transaction. The delivery service is off, so nobody sends the rows.
        for (var i = 0; i < 3; i++)
        {
            using var scope = old.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersDb>();
            var id = Guid.NewGuid();
            Outbox.Add(id);
            db.Orders.Add(new Order { Id = id, Kind = "outbox" });
            await scope.ServiceProvider.GetRequiredService<IPublishEndpoint>().Publish(new OrderPlaced(id, "outbox"));
            await db.SaveChangesAsync();
        }

        await bus.Publish(new OrderPlaced(Delayed, "delayed"));
        await UntilAsync("one waits for its redelivery", async () => await DelayedAsync() == 1);
        await old.StopAsync();

        await PublishFromV8Async(async publisher =>
        {
            for (var i = 0; i < 3; i++)
            {
                var id = Guid.NewGuid();
                Queued.Add(id);
                await publisher.Publish(new OrderPlaced(id, "queued"));
            }
            await publisher.Publish(new OrderPlaced(Done, "done"), context => context.MessageId = doneMessageId);
        });
        OrderPlacedV8.Bug = false;      // the cause of the failures is fixed from here on

        await UntilAsync("4 in the queue", async () => await QueueAsync("orders") == 4);
        Assert.Equal((3, 1, 4, 1), await LeftAsync());
        Logs.Lines.Clear();
        Say("left behind by v8: 3 outbox rows, 1 delayed, 4 in the queue, 1 in _error");
    }

    /// <summary>A service that is still on v8 and only publishes.</summary>
    protected async Task PublishFromV8Async(Func<IBus, Task> publish)
    {
        var publisher = OldService(consume: false, sendOutbox: false);
        await publisher.StartAsync();
        await publish(publisher.Services.GetRequiredService<IBus>());
        await publisher.StopAsync();
    }

    // ---- The four places where v8 can still have work. Read in the order in which a message moves.

    protected async Task<(int OutboxRows, int Delayed, int Queue, int Error)> LeftAsync() =>
        (await OutboxRowsAsync(), await DelayedAsync(), await QueueAsync("orders"), await QueueAsync("orders_error"));

    protected async Task<int> OutboxRowsAsync() => int.Parse(await PsqlAsync("""select count(*) from "OutboxMessage";"""));

    /// <summary>Messages in the queue: ready plus unacknowledged. 0 if the queue does not exist yet.</summary>
    protected Task<int> QueueAsync(string queue) => MessagesAsync(name => name == queue);

    protected Task<int> AllQueuesAsync() => MessagesAsync(_ => true);

    async Task<int> MessagesAsync(Func<string, bool> inQueue)
    {
        var lines = await RabbitMqCtlAsync("list_queues", "--silent", "name", "messages_ready", "messages_unacknowledged");
        return lines.Split('\n').Select(line => line.Trim().Split('\t')).Where(f => f.Length == 3 && inQueue(f[0])).Sum(f => int.Parse(f[1]) + int.Parse(f[2]));
    }

    /// <summary>The delayed-exchange plugin reports its waiting messages on the exchange, not on a queue.</summary>
    protected async Task<int> DelayedAsync()
    {
        using var exchanges = JsonDocument.Parse(await CurlAsync("exchanges/%2F?columns=name,type,messages_delayed"));
        return exchanges.RootElement.EnumerateArray()
            .Where(e => e.GetProperty("type").GetString() == "x-delayed-message")
            .Sum(e => e.TryGetProperty("messages_delayed", out var count) ? count.GetInt32() : 0);
    }

    /// <summary>Moves everything in orders_error to orders with a shovel that deletes itself when it is done.</summary>
    protected async Task MoveErrorsBackAsync()
    {
        await RabbitMqCtlAsync("set_parameter", "shovel", "orders-error-back",
            """{"src-protocol":"amqp091","src-uri":"amqp://","src-queue":"orders_error","src-delete-after":"queue-length","dest-protocol":"amqp091","dest-uri":"amqp://","dest-queue":"orders"}""");
        await UntilAsync("_error is empty", async () => await QueueAsync("orders_error") == 0);
        await UntilAsync("the shovel is gone", async () => !(await RabbitMqCtlAsync("list_parameters", "--silent")).Contains("orders-error-back"));
    }

    protected Task<string> PsqlAsync(string sql) => ExecAsync(_postgres, "psql", "-U", "postgres", "-d", "postgres", "-tAc", sql);

    protected Task<string> RabbitMqCtlAsync(params string[] arguments) => ExecAsync(_rabbitMq, ["rabbitmqctl", .. arguments]);

    static async Task<string> ExecAsync(IContainer container, params string[] command)
    {
        var result = await container.ExecAsync(command);
        Assert.True(result.ExitCode == 0, $"{string.Join(' ', command)}: {result.Stderr}");
        return result.Stdout.Trim();
    }

    protected async Task<string> CurlAsync(string path)
    {
        var user = Uri.UnescapeDataString(new Uri(_rabbitMq.GetConnectionString()).UserInfo);
        var url = $"http://{_rabbitMq.Hostname}:{_rabbitMq.GetMappedPublicPort(15672)}/api/{path}";
        using var curl = Process.Start(new ProcessStartInfo("curl", ["-sf", "-u", user, url]) { RedirectStandardOutput = true })!;
        var json = await curl.StandardOutput.ReadToEndAsync();
        await curl.WaitForExitAsync();
        Assert.Equal(0, curl.ExitCode);
        return json;
    }

    // ---- Results: both handlers write one row per call.

    protected async Task<int> TimesHandledAsync(params IEnumerable<Guid> orders) =>
        int.Parse(await QueryAsync($"select count(*) from handled where order_id in ({string.Join(",", orders.Select(id => $"'{id}'"))})"));

    /// <summary>For example "queued by wolverine x3". Sorted.</summary>
    protected async Task<string> HandledAsync()
    {
        var handled = await QueryAsync("select string_agg(line, ', ' order by line) from (select kind || ' by ' || by || ' x' || count(*) as line from handled group by kind, by) as lines");
        Say(handled);
        return handled;
    }

    protected async Task<string> QueryAsync(string sql)
    {
        await using var connection = new NpgsqlConnection(_postgres.GetConnectionString());
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection);
        return (await command.ExecuteScalarAsync())?.ToString() ?? "";
    }

    protected async Task UntilAsync(string what, Func<Task<bool>> reached, int seconds = 60)
    {
        var watch = Stopwatch.StartNew();
        while (!await reached())
        {
            if (watch.Elapsed.TotalSeconds > seconds)
            {
                foreach (var line in Logs.Lines.Distinct().Take(10)) Say(line);
                Assert.Fail($"Not reached in {seconds} s: {what}. Left: {await LeftAsync()}");
            }
            await Task.Delay(500);
        }
    }

    /// <summary>Time for a message to be handled once too often.</summary>
    protected static Task SettleAsync() => Task.Delay(TimeSpan.FromSeconds(5));

    protected void Say(string text) => output.WriteLine($"{DateTime.UtcNow:HH:mm:ss} {text}");
}

/// <summary>Keeps the warnings and errors, to print them when a test fails.</summary>
public sealed class Logs : ILoggerProvider, ILogger
{
    public readonly ConcurrentQueue<string> Lines = new();
    public ILogger CreateLogger(string category) => this;
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
    public bool IsEnabled(LogLevel level) => level is >= LogLevel.Warning and < LogLevel.None;
    public void Log<TState>(LogLevel level, EventId id, TState state, Exception? exception, Func<TState, Exception?, string> format)
    {
        if (IsEnabled(level)) Lines.Enqueue($"{level}: {format(state, exception).Split('\n')[0]} {exception?.Message.Split('\n')[0]}");
    }
    public void Dispose() { }
}
