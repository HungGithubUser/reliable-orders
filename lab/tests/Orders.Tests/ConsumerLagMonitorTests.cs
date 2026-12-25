using System.Diagnostics.Metrics;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

namespace Orders.Tests;

/// <summary>A consumer that gets nowhere shows, also when it is alive and throws nothing. The monitor's clock is moved by hand, so five
/// minutes pass in a second or so, and a busy machine changes nothing.</summary>
[Collection(nameof(InfrastructureCollection))]
public sealed class ConsumerLagMonitorTests : IDisposable
{
    private readonly Infrastructure _infra;
    private readonly KafkaOptions _options;
    private readonly ManualTime _clock = new();
    private readonly IMeterFactory _meters = new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>();
    private readonly IAdminClient _admin;
    private readonly IConsumer<Ignore, Ignore> _reader;
    private readonly IProducer<string, string> _producer;
    private readonly IConsumer<string, string> _group;
    private readonly ConsumerLagMonitor _monitor;

    public ConsumerLagMonitorTests(Infrastructure infra)
    {
        _infra = infra;
        _options = infra.NewKafkaOptions();
        _admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _options.BootstrapServers }).Build();
        _reader = ConsumerLagMonitor.GroupReader(_options);
        _producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        _group = new ConsumerBuilder<string, string>(new ConsumerConfig { BootstrapServers = _options.BootstrapServers, GroupId = _options.ConsumerGroup }).Build();
        _monitor = new ConsumerLagMonitor(_options, _clock, NullLogger<ConsumerLagMonitor>.Instance, _meters);
    }

    [Fact]
    public async Task A_consumer_that_is_alive_but_stuck_on_one_message_degrades_the_service_until_it_moves_again()
    {
        await KafkaTopics.EnsureAsync(_options);
        var projector = new OrderSummaryProjector(_infra.Db);
        var consumer = new OrderEventsConsumer(_options, projector, _infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            await ProduceOrderAsync(Guid.NewGuid());
            await EventuallyAsync(async () => { await ReadAsync(); return Lag()[1] == 0; });

            // Another transaction holds the next message's id, so the handler waits for it.
            var stuck = Guid.NewGuid();
            await using var other = await _infra.Db.OpenConnectionAsync();
            await using var tx = await other.BeginTransactionAsync();
            await using (var hold = new NpgsqlCommand($"insert into processed_messages (consumer, message_id) values ('{OrderSummaryProjector.ConsumerName}', '{stuck}')", other, tx))
                await hold.ExecuteNonQueryAsync();
            await ProduceOrderAsync(stuck);
            await ProduceOrderAsync(Guid.NewGuid());
            await EventuallyAsync(async () => await _infra.CountAsync("select count(*) from pg_stat_activity where wait_event_type = 'Lock' and query like 'insert into processed_messages%'") == 1);

            await ReadAsync();
            Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status); // the messages have only just arrived
            await WatchAsync(TimeSpan.FromMinutes(5));

            var health = await HealthAsync();
            Assert.Equal(HealthStatus.Degraded, health.Status);
            Assert.Contains("partition 1 is 2 message(s) behind and has not moved for 5 min", health.Description);
            Assert.Equal(new Dictionary<int, long> { [0] = 0, [1] = 2, [2] = 0 }, Lag());

            await tx.RollbackAsync();
            await EventuallyAsync(async () => { await ReadAsync(); return Lag()[1] == 0; });
            Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);
        }
        finally
        {
            await consumer.StopAsync(default);
        }
    }

    [Fact]
    public async Task A_consumer_that_is_behind_but_moves_is_healthy_until_it_stops_moving()
    {
        await KafkaTopics.EnsureAsync(_options);
        for (var i = 0; i < 50; i++) await ProduceOrderAsync(Guid.NewGuid());

        for (var handled = 1; handled <= 40; handled++) // more than six minutes, and never without a backlog
        {
            Commit(handled);
            await WatchAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(50 - handled, Lag()[1]);
            Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);
        }

        await WatchAsync(TimeSpan.FromSeconds(290));
        Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);
        await WatchAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(HealthStatus.Degraded, (await HealthAsync()).Status);
    }

    [Fact]
    public async Task A_group_without_committed_offsets_is_healthy_while_nothing_waits_and_degraded_when_messages_do()
    {
        await KafkaTopics.EnsureAsync(_options);
        await WatchAsync(TimeSpan.FromMinutes(10)); // nothing to read is not a fault, however long it lasts
        Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);

        await ProduceOrderAsync(Guid.NewGuid());
        await ProduceOrderAsync(Guid.NewGuid());
        await WatchAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(new Dictionary<int, long> { [0] = 0, [1] = 2, [2] = 0 }, Lag()); // nothing committed is not the same as nothing waiting
        Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);             // the quiet time before does not count

        await WatchAsync(TimeSpan.FromMinutes(5));
        Assert.Equal(HealthStatus.Degraded, (await HealthAsync()).Status);
    }

    [Fact]
    public async Task Messages_that_retention_deleted_do_not_wait()
    {
        await KafkaTopics.EnsureAsync(_options);
        for (var i = 0; i < 5; i++) await ProduceOrderAsync(Guid.NewGuid());
        Commit(1);
        await _admin.DeleteRecordsAsync([new TopicPartitionOffset(_options.Topic, 1, 3)]); // as retention does
        await ReadAsync();
        Assert.Equal(2, Lag()[1]); // not 4: two of those can never be read

        var consumer = new OrderEventsConsumer(_options, new OrderSummaryProjector(_infra.Db), _infra.Db, NullLogger<OrderEventsConsumer>.Instance);
        await consumer.StartAsync(default);
        try
        {
            await EventuallyAsync(async () => { await ReadAsync(); return Lag()[1] == 0; }); // the consumer starts at the first message that is left
        }
        finally
        {
            await consumer.StopAsync(default);
        }
    }

    [Fact]
    public async Task Without_an_answer_from_Kafka_the_lag_is_unknown_and_that_time_is_not_held_against_the_consumer()
    {
        await KafkaTopics.EnsureAsync(_options);
        await ProduceOrderAsync(Guid.NewGuid());
        Assert.Contains("unknown", (await HealthAsync()).Description); // not read yet
        await ReadAsync();
        Assert.Equal(1, Lag()[1]);

        using var unreachable = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = "127.0.0.1:1" }).Build();
        await Assert.ThrowsAnyAsync<KafkaException>(() => _monitor.RefreshAsync(unreachable, _reader).WaitAsync(TimeSpan.FromSeconds(60)));
        _clock.Now += TimeSpan.FromMinutes(10);
        var health = await HealthAsync();
        Assert.Equal(HealthStatus.Degraded, health.Status);
        Assert.Contains("unknown", health.Description);
        Assert.Empty(Lag()); // no old number, and no 0

        await ReadAsync(); // Kafka is back
        Assert.Equal(HealthStatus.Healthy, (await HealthAsync()).Status);
        await WatchAsync(TimeSpan.FromMinutes(5));
        Assert.Equal(HealthStatus.Degraded, (await HealthAsync()).Status);
    }

    [Fact]
    public async Task Readiness_reports_the_lag_over_http()
    {
        await using var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", _infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", _options.BootstrapServers);
            web.UseSetting("Kafka:Topic", _options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", _options.ConsumerGroup);
        });
        var http = app.CreateClient();

        await EventuallyAsync(async () =>
        {
            var body = await (await http.GetAsync("/health/ready")).Content.ReadFromJsonAsync<JsonElement>();
            var check = body.GetProperty("checks").EnumerateArray().SingleOrDefault(c => c.GetProperty("name").GetString() == "consumer");
            return check.ValueKind == JsonValueKind.Object && check.GetProperty("status").GetString() == "Healthy"
                && check.GetProperty("data").GetProperty("consumer_lag").EnumerateObject().Count() == _options.Partitions;
        });
    }

    /// <summary>Reads the numbers every 10 s of the monitor's clock, as the service does.</summary>
    private async Task WatchAsync(TimeSpan time)
    {
        for (var end = _clock.Now + time; _clock.Now < end;)
        {
            _clock.Now += TimeSpan.FromSeconds(10);
            await ReadAsync();
        }
    }

    /// <summary>One reading. Tried again if Kafka is slow to answer, for example because the topic is brand new; the clock stands still meanwhile.</summary>
    private Task ReadAsync() => EventuallyAsync(async () =>
    {
        try { await _monitor.RefreshAsync(_admin, _reader); return true; }
        catch (KafkaException) { return false; }
    });

    private Task<HealthCheckResult> HealthAsync() => _monitor.CheckHealthAsync(new HealthCheckContext());

    private void Commit(long offset) => _group.Commit([new TopicPartitionOffset(_options.Topic, 1, offset)]);

    /// <summary>Always to partition 1, so the other two stay empty.</summary>
    private Task ProduceOrderAsync(Guid messageId)
    {
        var order = Guid.NewGuid();
        return _producer.ProduceAsync(new TopicPartition(_options.Topic, 1), new Message<string, string>
        {
            Key = order.ToString(),
            Value = EventSerializer.Serialize(new OrderPlaced(order, "c-1", 10m, DateTimeOffset.UtcNow)),
            Headers = new Headers
            {
                { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(messageId.ToString()) },
                { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
            },
        });
    }

    /// <summary>The metric as an exporter reads it, per partition.</summary>
    private Dictionary<int, long> Lag()
    {
        var read = new Dictionary<int, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (ReferenceEquals(instrument.Meter.Scope, _meters) && instrument.Name == "orders.consumer.lag") l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) => read[(int)tags[0].Value!] = value);
        listener.Start();
        listener.RecordObservableInstruments();
        return read;
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(90);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in 90 s");
            await Task.Delay(250);
        }
    }

    public void Dispose()
    {
        _group.Dispose();
        _producer.Dispose();
        _reader.Dispose();
        _admin.Dispose();
    }

    private sealed class ManualTime : TimeProvider
    {
        public DateTimeOffset Now = DateTimeOffset.UtcNow;
        public override DateTimeOffset GetUtcNow() => Now;
    }
}
