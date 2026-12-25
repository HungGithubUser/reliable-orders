using System.Net.Http.Json;
using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Orders.Tests;

/// <summary>
/// Finding F1 of the sample reliability review: a database outage should delay message
/// processing, not dead-letter healthy messages or stop the service.
/// </summary>
public class DatabaseOutageTests : IAsyncLifetime
{
    private PostgreSqlContainer _postgres = null!;
    private KafkaContainer _kafka = null!;
    private KafkaOptions _options = null!;
    private WebApplicationFactory<Program> _app = null!;
    private readonly ConsumerFailures _consumerFailures = new();

    public async Task InitializeAsync()
    {
        _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());

        _options = new KafkaOptions
        {
            BootstrapServers = _kafka.GetBootstrapAddress(),
            Topic = $"orders-{Guid.NewGuid():N}",
            ConsumerGroup = $"order-summaries-{Guid.NewGuid():N}",
        };
        await Infrastructure.CreateTopicAsync(_options);
        // The first connection to a new PostgreSQL also loads its type catalogue, from a cold cache. On a busy machine that took
        // longer than the 2 s below, and the start failed before the test began. So it happens here, with Npgsql's normal timeouts.
        await using (var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString()))
            await new Schema(db).EnsureAsync();

        // Short timeouts: with Npgsql's defaults (15 s to connect, 30 s per command) a query sent to a frozen database
        // hangs through a 20 s outage and then succeeds, and the consumer never sees a failure.
        _app = StartApp(timeouts: ";Timeout=2;Command Timeout=2");
    }

    private WebApplicationFactory<Program> StartApp(string timeouts, int? maxPollIntervalMs = null, string? parkSlowMessageAfter = null)
    {
        var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", _postgres.GetConnectionString() + timeouts);
            web.UseSetting("Kafka:BootstrapServers", _options.BootstrapServers);
            web.UseSetting("Kafka:Topic", _options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", _options.ConsumerGroup);
            web.ConfigureLogging(logging => logging.AddProvider(_consumerFailures));
            if (parkSlowMessageAfter is not null) web.UseSetting("Kafka:ParkSlowMessageAfter", parkSlowMessageAfter);
            if (maxPollIntervalMs is { } ms)
            {
                web.UseSetting("Kafka:MaxPollIntervalMs", ms.ToString());
                web.UseSetting("Kafka:SessionTimeoutMs", ms.ToString());
            }
        });
        app.CreateClient(); // start the app
        return app;
    }

    [Fact]
    public async Task A_short_database_outage_does_not_stop_the_service()
    {
        var lifetime = _app.Services.GetRequiredService<IHostApplicationLifetime>();

        await _postgres.StopAsync(); // the database goes away; connections are refused

        await ProduceOrderPlacedAsync(Guid.NewGuid());

        await Task.Delay(TimeSpan.FromSeconds(15)); // a short outage: the consumer sees the message during it

        Assert.True(_consumerFailures.Count > 0, "The consumer did not try to handle the message during the outage, so this proves nothing");
        Assert.False(lifetime.ApplicationStopping.IsCancellationRequested,
            "The service stopped because the database was unavailable for 15 seconds");
    }

    [Fact]
    public async Task A_message_received_during_a_database_outage_is_applied_after_it_recovers()
    {
        var client = _app.CreateClient();
        await _postgres.PauseAsync(); // the database freezes: queries hang until they time out

        var id = Guid.NewGuid();
        await ProduceOrderPlacedAsync(id);
        await Task.Delay(TimeSpan.FromSeconds(20)); // the consumer receives the message during the outage
        Assert.True(_consumerFailures.Count > 0, "The consumer did not try to handle the message during the outage, so this proves nothing");

        await _postgres.UnpauseAsync();

        var deadline = DateTime.UtcNow.AddSeconds(90);
        while ((await client.GetAsync($"/orders/{id}")).StatusCode != System.Net.HttpStatusCode.OK)
        {
            Assert.True(DateTime.UtcNow < deadline, "The message was not applied after the database recovered");
            await Task.Delay(500);
        }

        await using var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using var cmd = db.CreateCommand("select count(*) from dead_letters");
        Assert.Equal(0L, (long)(await cmd.ExecuteScalarAsync())!); // an outage is not the message's fault
    }

    /// <summary>Here the check for earlier dead letters works, and so does writing a dead letter: only the projector's work fails.
    /// A migration or VACUUM FULL that locks its table does that. The projector times out more often than the 5 attempts
    /// a poison message gets, so only treating a timeout as an outage keeps this healthy message out of the dead letters.</summary>
    [Theory]
    [InlineData("client")] // the 2 s command timeout
    [InlineData("server")] // statement_timeout, which Npgsql does not call transient
    public async Task An_outage_that_only_hits_the_projector_never_dead_letters_the_message(string timeout)
    {
        if (timeout == "server")
        {
            await _app.DisposeAsync();
            _app = StartApp(timeouts: ";Options=-c statement_timeout=2s");
        }
        const int moreThanThePoisonLimit = 6;
        var client = _app.CreateClient();
        await using var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using var migration = await db.OpenConnectionAsync();
        await using var tableLock = await migration.BeginTransactionAsync();
        await using (var cmd = new Npgsql.NpgsqlCommand("lock table processed_messages in access exclusive mode", migration, tableLock))
            await cmd.ExecuteNonQueryAsync();

        var id = Guid.NewGuid();
        await ProduceOrderPlacedAsync(id);

        // Each attempt is its own transaction, blocked for the 2 s timeout: count the different ones.
        var attempts = new HashSet<DateTime>();
        var deadline = DateTime.UtcNow.AddSeconds(120);
        while (attempts.Count < moreThanThePoisonLimit)
        {
            await using (var cmd = db.CreateCommand(
                "select xact_start from pg_stat_activity where wait_event_type = 'Lock' and query like 'insert into processed_messages%'"))
            await using (var reader = await cmd.ExecuteReaderAsync())
                while (await reader.ReadAsync()) attempts.Add(reader.GetDateTime(0));

            Assert.True(await CountDeadLettersAsync() == 0, $"A healthy message was dead-lettered after {attempts.Count} timed-out attempts");
            Assert.True(DateTime.UtcNow < deadline, $"Only {attempts.Count} attempts seen");
            await Task.Delay(100);
        }

        await tableLock.RollbackAsync(); // the migration is done

        deadline = DateTime.UtcNow.AddSeconds(90);
        while ((await client.GetAsync($"/orders/{id}")).StatusCode != System.Net.HttpStatusCode.OK)
        {
            Assert.True(DateTime.UtcNow < deadline, "The message was not applied after the lock was released");
            await Task.Delay(500);
        }
        Assert.Equal(0L, await CountDeadLettersAsync());

        async Task<long> CountDeadLettersAsync()
        {
            await using var cmd = db.CreateCommand("select count(*) from dead_letters");
            return (long)(await cmd.ExecuteScalarAsync())!;
        }
    }

    /// <summary>The database is fine, but the statement for one message always runs into statement_timeout: a bad plan, a slow
    /// trigger. The retries also take longer than max.poll.interval.ms, as they do with the defaults (15 and 5 minutes).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)] // no key, so the consumer cannot recognise it by the order's open dead letter when it comes again
    public async Task A_message_that_always_times_out_is_parked_after_a_while_and_the_partition_moves_on(bool hasKey)
    {
        await _app.DisposeAsync();
        _app = StartApp(timeouts: ";Options=-c statement_timeout=1s", maxPollIntervalMs: 6000, parkSlowMessageAfter: "00:00:08");
        var client = _app.CreateClient();
        await using var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await MakeOneCustomerSlowAsync(db);

        Guid slow = Guid.NewGuid(), next = Guid.NewGuid();
        await ProduceOrderPlacedAsync(slow, customerId: "slow", partition: 0, hasKey);
        await ProduceOrderPlacedAsync(next, partition: 0);

        var deadline = DateTime.UtcNow.AddSeconds(90);
        while ((await client.GetAsync($"/orders/{next}")).StatusCode != System.Net.HttpStatusCode.OK)
        {
            Assert.True(DateTime.UtcNow < deadline, "The order behind the slow message was not applied in 90 s");
            await Task.Delay(500);
        }
        await using var parked = db.CreateCommand("select error from dead_letters where payload like $1");
        parked.Parameters.Add(new Npgsql.NpgsqlParameter { Value = $"%{slow}%" });
        Assert.Contains("timed out", (string?)await parked.ExecuteScalarAsync());
    }

    /// <summary>A limit of this sample, described in the README: one loop reads all partitions, so they all wait for the slow message.</summary>
    [Fact]
    public async Task While_a_slow_message_is_retried_the_other_partitions_wait_too()
    {
        await _app.DisposeAsync();
        _app = StartApp(timeouts: ";Options=-c statement_timeout=1s", parkSlowMessageAfter: "00:00:20");
        var client = _app.CreateClient();
        await using var db = Npgsql.NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await MakeOneCustomerSlowAsync(db);

        Guid slow = Guid.NewGuid(), other = Guid.NewGuid();
        await ProduceOrderPlacedAsync(slow, customerId: "slow", partition: 0);
        await WaitForAsync(async () => await CountAsync("select count(*) from pg_stat_activity where wait_event = 'PgSleep'") > 0, "The slow message was not tried");
        await ProduceOrderPlacedAsync(other, partition: 1);
        await WaitForAsync(async () => (await client.GetAsync($"/orders/{other}")).StatusCode == System.Net.HttpStatusCode.OK, "The order on the other partition was not applied");

        Assert.Equal(1, await CountAsync("select count(*) from dead_letters")); // the slow message was parked first

        async Task<long> CountAsync(string sql)
        {
            await using var cmd = db.CreateCommand(sql);
            return (long)(await cmd.ExecuteScalarAsync())!;
        }

        static async Task WaitForAsync(Func<Task<bool>> condition, string otherwise)
        {
            for (var deadline = DateTime.UtcNow.AddSeconds(90); !await condition(); await Task.Delay(100))
                Assert.True(DateTime.UtcNow < deadline, otherwise);
        }
    }

    private static async Task MakeOneCustomerSlowAsync(Npgsql.NpgsqlDataSource db)
    {
        await using var cmd = db.CreateCommand("""
            create function slow_customer() returns trigger language plpgsql as $$
            begin
                if new.customer_id = 'slow' then perform pg_sleep(5); end if;
                return new;
            end $$;
            create trigger slow_customer before insert on order_summaries for each row execute function slow_customer();
            """);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>The handler waits for the database and does not poll. After max.poll.interval.ms the consumer leaves the group,
    /// and the next Consume throws.</summary>
    [Fact]
    public async Task An_outage_longer_than_max_poll_interval_does_not_stop_the_service()
    {
        await _app.DisposeAsync();
        _app = StartApp(timeouts: "", maxPollIntervalMs: 6000); // default timeouts: one query hangs for the whole outage
        var client = _app.CreateClient();
        var lifetime = _app.Services.GetRequiredService<IHostApplicationLifetime>();
        var before = Guid.NewGuid();
        await ProduceOrderPlacedAsync(before);
        await WaitUntilAppliedAsync(before); // the consumer has joined the group

        await _postgres.PauseAsync();
        var during = Guid.NewGuid();
        await ProduceOrderPlacedAsync(during);
        await Task.Delay(TimeSpan.FromSeconds(12));
        await _postgres.UnpauseAsync();

        await WaitUntilAppliedAsync(during);
        var after = Guid.NewGuid();
        await ProduceOrderPlacedAsync(after);
        await WaitUntilAppliedAsync(after); // the consumer is back in the group

        async Task WaitUntilAppliedAsync(Guid id)
        {
            var deadline = DateTime.UtcNow.AddSeconds(45);
            while (true)
            {
                Assert.False(lifetime.ApplicationStopping.IsCancellationRequested, "The service stopped because the outage was longer than max.poll.interval.ms");
                if ((await client.GetAsync($"/orders/{id}")).StatusCode == System.Net.HttpStatusCode.OK) return;
                Assert.True(DateTime.UtcNow < deadline, "The message was not applied");
                await Task.Delay(500);
            }
        }
    }

    /// <summary>Counts what OrderEventsConsumer logs when it could not handle a message it received.</summary>
    private sealed class ConsumerFailures : ILoggerProvider, ILogger
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public ILogger CreateLogger(string category) => category == typeof(OrderEventsConsumer).FullName ? this : NullLogger.Instance;
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => level >= LogLevel.Warning;
        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> formatter)
        {
            if (level >= LogLevel.Warning && ex is not ConsumeException) Interlocked.Increment(ref _count);
        }
        public void Dispose() { }
    }

    private async Task ProduceOrderPlacedAsync(Guid id, string customerId = "c-1", int? partition = null, bool hasKey = true)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        await producer.ProduceAsync(new TopicPartition(_options.Topic, partition ?? Partition.Any), new Message<string, string>
        {
            Key = hasKey ? id.ToString() : null!,
            Value = EventSerializer.Serialize(new OrderPlaced(id, customerId, 10m, DateTimeOffset.UtcNow)),
            Headers = new Headers
            {
                { MessageHeaders.MessageId, Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) },
                { MessageHeaders.Type, Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
            },
        });
    }

    public async Task DisposeAsync()
    {
        try { await _app.DisposeAsync(); } catch (Exception) { /* the host may already have stopped */ }
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}
