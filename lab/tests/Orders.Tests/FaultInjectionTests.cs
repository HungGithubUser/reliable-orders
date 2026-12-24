using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;
using Testcontainers.Kafka;

namespace Orders.Tests;

/// <summary>
/// Breaks real infrastructure on purpose and checks that nothing is lost or applied twice.
/// Each test gets its own Kafka broker, so freezing it cannot disturb other tests.
/// </summary>
[Collection(nameof(InfrastructureCollection))]
public class FaultInjectionTests(Infrastructure infra) : IAsyncLifetime
{
    private KafkaContainer _kafka = null!;
    private KafkaOptions _options = null!;
    private WebApplicationFactory<Program> _app = null!;
    private HttpClient _http = null!;

    public async Task InitializeAsync()
    {
        _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.7.1").Build();
        await _kafka.StartAsync();

        _options = infra.NewKafkaOptions();
        _options.BootstrapServers = _kafka.GetBootstrapAddress();

        _app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", _options.BootstrapServers);
            web.UseSetting("Kafka:Topic", _options.Topic);
            web.UseSetting("Kafka:ConsumerGroup", _options.ConsumerGroup);
        });
        _http = _app.CreateClient(); // starts the app: schema, topic, relay and consumer
    }

    [Fact]
    public async Task Orders_are_accepted_while_the_broker_is_frozen_and_delivered_after_it_recovers()
    {
        var before = Guid.NewGuid();
        await PlaceAsync(before);
        await EventuallyAsync(before, s => s.Status == "Placed"); // the whole pipeline is warm

        await _kafka.PauseAsync(); // the broker process freezes: connections hang, nothing is refused

        var during = Guid.NewGuid();
        var clock = Stopwatch.StartNew();
        var response = await PlaceAsync(during);
        clock.Stop();

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(2), $"The request waited {clock.Elapsed} for something");

        await Task.Delay(TimeSpan.FromSeconds(3));
        Assert.Equal(1, await infra.CountAsync(
            "select count(*) from outbox where stream_id = $1 and published_at is null", during));

        await _kafka.UnpauseAsync();

        await EventuallyAsync(during, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        Assert.Equal(0, await infra.CountAsync(
            "select count(*) from outbox where stream_id = $1 and published_at is null", during));
    }

    [Fact]
    public async Task Messages_published_twice_are_applied_once()
    {
        var id = Guid.NewGuid();
        await PlaceAsync(id);
        await _http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-1" });
        await EventuallyAsync(id, s => s.Status == "Paid");

        // Applying an event twice would leave the same row behind, so the row itself cannot show it. Without the row,
        // a second OrderPlaced that is applied creates it again.
        await infra.ExecuteAsync("delete from order_summaries where order_id = $1", id);

        // Reproduce a relay that crashed after Kafka acknowledged the messages but before it marked them:
        // the rows look unpublished again, so the running relay publishes them a second time.
        await infra.ExecuteAsync("update outbox set published_at = null where stream_id = $1", id);
        await EventuallyAsync(() => infra.CountAsync(
            "select count(*) from outbox where stream_id = $1 and published_at is null", id), 0);
        await WaitForConsumerToCatchUpAsync();

        Assert.Equal(4, CountMessagesInTopicWithKey(id.ToString())); // Kafka really holds the duplicates
        Assert.Equal(2, await infra.CountAsync(                     // ...and each was applied once
            "select count(*) from processed_messages where message_id in (select id from outbox where stream_id = $1)", id));
        Assert.Null(await GetAsync(id));                             // the second delivery changed nothing
    }

    [Fact]
    public async Task A_message_that_cannot_be_parsed_is_parked_and_the_partition_keeps_moving()
    {
        // Produced straight to the topic, as a buggy producer in another service would: one copy on every partition,
        // so whichever partition the next order lands on, it is queued right behind a poison message.
        var poisonIds = await ProducePoisonOnEveryPartitionAsync(Guid.NewGuid().ToString(), "{ this is not json", "OrderPaid");

        var orderId = Guid.NewGuid();
        await PlaceAsync(orderId);

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        foreach (var poisonId in poisonIds)
        {
            await EventuallyAsync(() => infra.CountAsync("select count(*) from dead_letters where message_id = $1", poisonId), 1); // the order waited only for the one on its own partition
        }
    }

    [Theory]
    [InlineData("a value with a NUL byte")] // what Confluent's Schema Registry serializers write starts with one
    [InlineData("no value")]                // a tombstone
    [InlineData("a key with a NUL byte")]
    public async Task A_message_that_PostgreSQL_text_cannot_hold_is_parked_too(string problem)
    {
        var poisonKey = Guid.NewGuid() + (problem.StartsWith("a key") ? "\0" : "");
        var poisonIds = await ProducePoisonOnEveryPartitionAsync(poisonKey, problem == "no value" ? null : "\0\0\0\0\u0001x", "OrderPaid");

        var orderId = Guid.NewGuid();
        await PlaceAsync(orderId);

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        foreach (var poisonId in poisonIds)
        {
            await EventuallyAsync(() => infra.CountAsync("select count(*) from dead_letters where message_id = $1", poisonId), 1); // the order waited only for the one on its own partition
        }
    }

    [Theory]
    [InlineData("a message-id header without a value")] // Kafka allows a header whose value is null
    [InlineData("a type header without a value")]
    [InlineData("a very long key")]                     // longer than a PostgreSQL B-tree index accepts (about 2,700 bytes)
    public async Task A_message_with_an_unusual_header_or_key_is_parked_too(string problem)
    {
        // Random, because PostgreSQL compresses a repetitive text before it measures it.
        var poisonKey = problem == "a very long key" ? Convert.ToHexString(RandomNumberGenerator.GetBytes(4_000)) : Guid.NewGuid().ToString();
        await ProducePoisonOnEveryPartitionAsync(poisonKey, "{ this is not json", "OrderPaid", emptyHeader: problem switch
        {
            "a message-id header without a value" => MessageHeaders.MessageId,
            "a type header without a value" => MessageHeaders.Type,
            _ => null,
        });

        var orderId = Guid.NewGuid();
        await PlaceAsync(orderId);

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        await EventuallyAsync(() => infra.CountAsync("select count(*) from dead_letters where entity_key = $1", poisonKey), _options.Partitions);
    }

    [Fact]
    public async Task A_message_without_headers_is_parked_instead_of_stopping_the_consumer()
    {
        var poisonKey = Guid.NewGuid().ToString();
        await ProducePoisonOnEveryPartitionAsync(poisonKey, "{}", type: null);

        var orderId = Guid.NewGuid();
        await PlaceAsync(orderId);

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        await EventuallyAsync(() => infra.CountAsync("select count(*) from dead_letters where entity_key = $1 and error like 'Missing header%'", poisonKey), _options.Partitions);
    }

    [Fact]
    public async Task Later_messages_of_an_order_with_a_dead_letter_are_parked_and_replayed_in_order_after_a_fix()
    {
        var poisoned = Guid.NewGuid();
        var other = Guid.NewGuid();
        var poisonIds = await ProducePoisonOnEveryPartitionAsync(poisoned.ToString(), "{ this is not json", "OrderPaid");

        await PlaceAsync(poisoned); // queued behind the poison message with the same key
        await PlaceAsync(other);

        await EventuallyAsync(other, s => s.Status == "Placed", TimeSpan.FromSeconds(60)); // other orders keep flowing
        await EventuallyAsync(() => infra.CountAsync(
            "select count(*) from dead_letters where entity_key = $1 and resolved_at is null", poisoned.ToString()), poisonIds.Count + 1);
        Assert.Null(await GetAsync(poisoned)); // OrderPlaced was parked, not applied behind a missing message

        var parked = await _http.GetFromJsonAsync<List<ParkedMessage>>($"/admin/dead-letters/{poisoned}");
        Assert.Equal(poisonIds.Count + 1, parked!.Count);
        Assert.Single(parked, p => p.Type == "OrderPlaced" && p.Error.StartsWith("Parked behind"));

        // Replaying before the fix stops at the first message that still fails, and applies nothing after it.
        var refused = await _http.PostAsync($"/admin/dead-letters/{poisoned}/replay", null);
        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        Assert.Null(await GetAsync(poisoned));

        // The "fix" for a malformed message is to skip it; then the parked OrderPlaced is applied.
        foreach (var poisonId in poisonIds)
        {
            Assert.Equal(HttpStatusCode.NoContent, (await _http.PostAsync($"/admin/dead-letters/messages/{poisonId}/skip", null)).StatusCode);
        }
        var replay = await _http.PostAsync($"/admin/dead-letters/{poisoned}/replay", null);
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
        Assert.Equal(1, (await replay.Content.ReadFromJsonAsync<ReplayResult>())!.Replayed);
        Assert.Equal("Placed", (await GetAsync(poisoned))!.Status);

        // Nothing is open for the order any more, so its next event flows straight through.
        await _http.PostAsJsonAsync($"/orders/{poisoned}/payment", new { paymentId = "pay-1" });
        await EventuallyAsync(poisoned, s => s.Status == "Paid", TimeSpan.FromSeconds(60));
    }

    // --- helpers -------------------------------------------------------------------------------

    private Task<HttpResponseMessage> PlaceAsync(Guid id) =>
        _http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m });

    private async Task<OrderSummary?> GetAsync(Guid id)
    {
        var response = await _http.GetAsync($"/orders/{id}");
        return response.IsSuccessStatusCode ? await response.Content.ReadFromJsonAsync<OrderSummary>() : null;
    }

    private async Task<OrderSummary> EventuallyAsync(Guid id, Func<OrderSummary, bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (DateTime.UtcNow < deadline)
        {
            if (await GetAsync(id) is { } summary && condition(summary)) return summary;
            await Task.Delay(200);
        }
        throw new TimeoutException($"Order {id} did not reach the expected state in time");
    }

    private static async Task EventuallyAsync(Func<Task<long>> query, long expected)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            if (await query() == expected) return;
            await Task.Delay(200);
        }
        throw new TimeoutException($"Value did not become {expected} in time");
    }

    /// <summary>
    /// To assert that something did NOT happen (a duplicate was not applied), first make sure the
    /// consumer has actually seen every message: its committed offsets reach the end of each partition.
    /// </summary>
    private async Task WaitForConsumerToCatchUpAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _options.BootstrapServers }).Build();
        using var probe = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = $"probe-{Guid.NewGuid():N}",
        }).Build();
        var partitions = Enumerable.Range(0, _options.Partitions).Select(p => new TopicPartition(_options.Topic, p)).ToList();

        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var committed = (await admin.ListConsumerGroupOffsetsAsync(
                [new ConsumerGroupTopicPartitions(_options.ConsumerGroup, partitions)]))[0].Partitions;
            var caughtUp = committed.All(c =>
            {
                var end = probe.QueryWatermarkOffsets(c.TopicPartition, TimeSpan.FromSeconds(5)).High.Value;
                var position = c.Offset == Offset.Unset ? 0 : c.Offset.Value;
                return position >= end;
            });
            if (caughtUp) return;
            await Task.Delay(200);
        }
        throw new TimeoutException("The consumer did not catch up with the topic in time");
    }

    private int CountMessagesInTopicWithKey(string key)
    {
        using var reader = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = $"reader-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        reader.Subscribe(_options.Topic);

        var count = 0;
        var quietUntil = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < quietUntil)
        {
            var result = reader.Consume(TimeSpan.FromMilliseconds(500));
            if (result is null) continue;
            if (result.Message.Key == key) count++;
            quietUntil = DateTime.UtcNow.AddSeconds(3); // stop 3 s after the last message
        }
        reader.Close();
        return count;
    }

    /// <summary>Produces the same bad message to every partition (explicitly, bypassing the key); returns the message ids.</summary>
    private async Task<List<Guid>> ProducePoisonOnEveryPartitionAsync(string key, string? value, string? type, string? emptyHeader = null)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        var ids = new List<Guid>();
        for (var p = 0; p < _options.Partitions; p++)
        {
            var headers = new Headers();
            if (type is not null)
            {
                var id = Guid.NewGuid();
                ids.Add(id);
                headers.Add(MessageHeaders.MessageId, emptyHeader == MessageHeaders.MessageId ? null : Encoding.UTF8.GetBytes(id.ToString()));
                headers.Add(MessageHeaders.Type, emptyHeader == MessageHeaders.Type ? null : Encoding.UTF8.GetBytes(type));
            }
            await producer.ProduceAsync(new TopicPartition(_options.Topic, p), new Message<string, string> { Key = key, Value = value!, Headers = headers });
        }
        return ids;
    }

    public async Task DisposeAsync()
    {
        _http.Dispose();
        await _app.DisposeAsync();
        await _kafka.DisposeAsync();
    }
}
