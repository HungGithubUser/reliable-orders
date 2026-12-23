using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit.Abstractions;

namespace Orders.Tests;

/// <summary>
/// A message consumer running as a .NET BackgroundService: what an unhandled exception does to the host, what blocking
/// code before the first await does to startup, and what a graceful shutdown does to a message that is being handled.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class BackgroundServiceTests(Infrastructure infra, ITestOutputHelper output)
{
    [Fact]
    public void Defaults()
    {
        var options = new HostOptions();
        output.WriteLine($"ShutdownTimeout default: {options.ShutdownTimeout.TotalSeconds} s; BackgroundServiceExceptionBehavior default: {options.BackgroundServiceExceptionBehavior}; Environment.Version {Environment.Version}");
        Assert.Equal(BackgroundServiceExceptionBehavior.StopHost, options.BackgroundServiceExceptionBehavior);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // 1. An unhandled exception in ExecuteAsync

    sealed class Failing : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Delay(1000, stoppingToken);
            throw new InvalidOperationException("handler bug");
        }
    }

    sealed class Heartbeat : BackgroundService
    {
        public int Ticks;
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                Interlocked.Increment(ref Ticks);
                try { await Task.Delay(100, stoppingToken); } catch (OperationCanceledException) { }
            }
        }
    }

    sealed class Capture : ILoggerProvider, ILogger
    {
        public readonly System.Collections.Concurrent.ConcurrentQueue<string> Errors = new();
        public ILogger CreateLogger(string categoryName) => this;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        { if (logLevel >= LogLevel.Error) Errors.Enqueue($"{logLevel} {eventId.Name}: {formatter(state, exception).Split('\n')[0]} ({exception?.GetType().Name})"); }
        public void Dispose() { }
    }

    [Theory]
    [InlineData(BackgroundServiceExceptionBehavior.StopHost)]
    [InlineData(BackgroundServiceExceptionBehavior.Ignore)]
    public async Task An_unhandled_exception_in_one_service(BackgroundServiceExceptionBehavior behavior)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        var capture = new Capture();
        builder.Logging.AddProvider(capture);
        builder.Services.Configure<HostOptions>(o => o.BackgroundServiceExceptionBehavior = behavior);
        Environment.ExitCode = 0;
        builder.Services.AddSingleton<Heartbeat>();
        builder.Services.AddHostedService(sp => sp.GetRequiredService<Heartbeat>());
        builder.Services.AddSingleton<Failing>();
        builder.Services.AddHostedService(sp => sp.GetRequiredService<Failing>());
        using var host = builder.Build();

        var clock = Stopwatch.StartNew();
        double? stoppingAt = null;
        var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        lifetime.ApplicationStopping.Register(() => stoppingAt = clock.Elapsed.TotalSeconds);
        var started = new TaskCompletionSource();
        lifetime.ApplicationStarted.Register(() => started.TrySetResult());
        var heartbeat = host.Services.GetRequiredService<Heartbeat>();
        var failing = host.Services.GetRequiredService<Failing>();
        var run = host.RunAsync();                            // as Program.cs does: run until the application is told to stop
        await started.Task;
        await Task.Delay(1500);
        var ticksAt1_5 = heartbeat.Ticks;
        await Task.Delay(1500);
        var ticksAt3 = heartbeat.Ticks;

        var runEnded = run.IsCompleted;
        output.WriteLine($"{behavior}: host run ended: {runEnded}; ApplicationStopping at {(stoppingAt is null ? "never" : $"{stoppingAt:F1} s")}; failing service task {failing.ExecuteTask?.Status}; heartbeat ticks at 1.5 s {ticksAt1_5}, at 3 s {ticksAt3}");
        if (behavior == BackgroundServiceExceptionBehavior.StopHost)
        {
            Assert.NotNull(stoppingAt);                       // the whole host shuts down
            Assert.True(runEnded);
            Assert.Equal(ticksAt1_5, ticksAt3);               // and takes the healthy service with it
        }
        else
        {
            Assert.Null(stoppingAt);                          // the host keeps running...
            Assert.Equal(TaskStatus.Faulted, failing.ExecuteTask?.Status);   // ...with the failed service silently gone
            Assert.True(ticksAt3 > ticksAt1_5);
        }
        if (!run.IsCompleted) lifetime.StopApplication();
        await run;
        output.WriteLine($"  errors logged: {capture.Errors.Count}: {string.Join(" | ", capture.Errors)}; Environment.ExitCode after the run: {Environment.ExitCode}");
    }

    // ---------------------------------------------------------------------------------------------------------------
    // 2. Blocking code before the first await (Consume is a blocking call)

    sealed class BlocksBeforeFirstAwait : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            Thread.Sleep(3000);                               // like consumer.Consume(stoppingToken) with nothing to read
            await Task.Delay(Timeout.Infinite, stoppingToken).ContinueWith(_ => { });
        }
    }

    sealed class StartedAfter(Stopwatch clock) : IHostedService
    {
        public double StartedAt = -1;
        public Task StartAsync(CancellationToken cancellationToken) { StartedAt = clock.Elapsed.TotalSeconds; return Task.CompletedTask; }
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    [Fact]
    public async Task Blocking_before_the_first_await_and_startup()
    {
        var clock = new Stopwatch();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddHostedService<BlocksBeforeFirstAwait>();
        var next = new StartedAfter(clock);
        builder.Services.AddHostedService(_ => next);
        using var host = builder.Build();

        clock.Start();
        await host.StartAsync();
        var startAsyncTook = clock.Elapsed.TotalSeconds;
        output.WriteLine($"host.StartAsync took {startAsyncTook:F2} s; the service registered after it started at {next.StartedAt:F2} s");
        await host.StopAsync();
        Assert.True(startAsyncTook < 2, $"StartAsync took {startAsyncTook:F2} s: it waited for the 3 s of blocking code");
        Assert.InRange(next.StartedAt, 0, 2);
    }

    // ---------------------------------------------------------------------------------------------------------------
    // 3. Graceful shutdown while a Kafka message is being handled

    public enum Handler { IgnoresTheToken, StopsOnTheToken }

    sealed class SlowKafkaConsumer(ConsumerConfig config, string topic, Handler handler, Stopwatch clock, ITestOutputHelper output) : BackgroundService
    {
        public readonly TaskCompletionSource Received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public double? HandlerFinishedAt, CommittedAt;
        public string? Outcome;

        protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Run(async () =>
        {
            using var consumer = new ConsumerBuilder<string, string>(config).Build();
            consumer.Subscribe(topic);
            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    var r = consumer.Consume(stoppingToken);
                    Received.TrySetResult();
                    if (handler == Handler.IgnoresTheToken) await Task.Delay(8000);              // the work, unaware of shutdown
                    else await Task.Delay(8000, stoppingToken);
                    HandlerFinishedAt = clock.Elapsed.TotalSeconds;
                    consumer.Commit(r);
                    CommittedAt = clock.Elapsed.TotalSeconds;
                }
                Outcome = "loop ended";
            }
            catch (OperationCanceledException) { Outcome = $"cancelled at {clock.Elapsed.TotalSeconds:F1} s"; }
            catch (Exception ex) { Outcome = $"{ex.GetType().Name}: {ex.Message}"; }
            finally { consumer.Close(); output.WriteLine($"  consumer closed at {clock.Elapsed.TotalSeconds:F1} s ({Outcome})"); }
        });
    }

    [Theory]
    [InlineData(Handler.IgnoresTheToken, 3)]
    [InlineData(Handler.IgnoresTheToken, 15)]
    [InlineData(Handler.StopsOnTheToken, 15)]
    public async Task Stopping_the_host_while_a_message_is_being_handled(Handler handler, int shutdownTimeoutSeconds)
    {
        var topic = $"bgsvc-{Guid.NewGuid():N}";
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build())
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
        using (var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = infra.KafkaBootstrapServers }).Build())
            await producer.ProduceAsync(topic, new Message<string, string> { Key = "order-1", Value = "{}" });

        var group = $"g-{Guid.NewGuid():N}";
        var config = new ConsumerConfig
        {
            BootstrapServers = infra.KafkaBootstrapServers, GroupId = group,
            AutoOffsetReset = AutoOffsetReset.Earliest, EnableAutoCommit = false,
        };
        var clock = new Stopwatch();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(shutdownTimeoutSeconds));
        var service = new SlowKafkaConsumer(config, topic, handler, clock, output);
        builder.Services.AddHostedService(_ => service);
        using var host = builder.Build();

        await host.StartAsync();
        await service.Received.Task.WaitAsync(TimeSpan.FromSeconds(30));
        clock.Start();                                        // t = 0: the message is being handled
        await Task.Delay(1000);
        var stopRequestedAt = clock.Elapsed.TotalSeconds;
        string stopResult;
        try { await host.StopAsync(); stopResult = "returned"; }
        catch (Exception ex) { stopResult = $"threw {ex.GetType().Name}"; }
        var stoppedAt = clock.Elapsed.TotalSeconds;
        var committedWhenStopped = service.CommittedAt is not null;

        // What a restarted instance would see: the group's committed offset at the moment the host finished stopping.
        using var check = new ConsumerBuilder<string, string>(config).Build();
        var committed = check.Committed([new TopicPartition(topic, 0)], TimeSpan.FromSeconds(10)).Single().Offset;

        output.WriteLine($"{handler}, ShutdownTimeout {shutdownTimeoutSeconds} s: StopAsync called at {stopRequestedAt:F1} s, {stopResult} at {stoppedAt:F1} s; " +
                         $"handler finished {(service.HandlerFinishedAt is null ? "not yet" : $"at {service.HandlerFinishedAt:F1} s")}; " +
                         $"committed when the host had stopped: {committedWhenStopped}; group offset then: {committed}");
        await Task.Delay(9000);                               // let an abandoned handler finish, to see what it does after the host stopped
        output.WriteLine($"  9 s later: handler finished {(service.HandlerFinishedAt is null ? "never" : $"at {service.HandlerFinishedAt:F1} s")}, committed {(service.CommittedAt is null ? "never" : $"at {service.CommittedAt:F1} s")}");

        if (handler == Handler.IgnoresTheToken && shutdownTimeoutSeconds == 3) Assert.False(committedWhenStopped);
        if (handler == Handler.IgnoresTheToken && shutdownTimeoutSeconds == 15) Assert.True(committedWhenStopped);
        if (handler == Handler.StopsOnTheToken) { Assert.False(committedWhenStopped); Assert.True(stoppedAt - stopRequestedAt < 3); }
    }
}
