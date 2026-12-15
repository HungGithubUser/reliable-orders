using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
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

        // Reproduce a relay that crashed after Kafka acknowledged the messages but before it marked them:
        // the rows look unpublished again, so the running relay publishes them a second time.
        await infra.ExecuteAsync("update outbox set published_at = null where stream_id = $1", id);
        await EventuallyAsync(() => infra.CountAsync(
            "select count(*) from outbox where stream_id = $1 and published_at is null", id), 0);
        await WaitForConsumerToCatchUpAsync();

        Assert.Equal(4, CountMessagesInTopicWithKey(id.ToString())); // Kafka really holds the duplicates
        Assert.Equal(2, await infra.CountAsync(                     // ...and each was applied once
            "select count(*) from processed_messages where message_id in (select id from outbox where stream_id = $1)", id));
        Assert.Equal("Paid", (await GetAsync(id))!.Status);
    }

    [Fact]
    public async Task A_message_that_cannot_be_parsed_is_parked_and_the_partition_keeps_moving()
    {
        var orderId = Guid.NewGuid();
        var poisonId = Guid.NewGuid();

        // Produced straight to the topic, as a buggy producer in another service would.
        await ProduceRawAsync(orderId.ToString(), "{ this is not json", new()
        {
            [MessageHeaders.MessageId] = poisonId.ToString(),
            [MessageHeaders.Type] = "OrderPaid",
        });

        await PlaceAsync(orderId); // same key, same partition: queued right behind the poison message

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        Assert.Equal(1, await infra.CountAsync("select count(*) from dead_letters where message_id = $1", poisonId));
    }

    [Fact]
    public async Task A_message_without_headers_is_parked_instead_of_stopping_the_consumer()
    {
        var orderId = Guid.NewGuid();
        await ProduceRawAsync(orderId.ToString(), "{}", headers: new());

        await PlaceAsync(orderId);

        await EventuallyAsync(orderId, s => s.Status == "Placed", TimeSpan.FromSeconds(60));
        Assert.True(await infra.CountAsync("select count(*) from dead_letters where error like 'Missing header%'") >= 1);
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

    private async Task ProduceRawAsync(string key, string value, Dictionary<string, string> headers)
    {
        using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = _options.BootstrapServers }).Build();
        var kafkaHeaders = new Headers();
        foreach (var (name, headerValue) in headers) kafkaHeaders.Add(name, Encoding.UTF8.GetBytes(headerValue));
        await producer.ProduceAsync(_options.Topic, new Message<string, string> { Key = key, Value = value, Headers = kafkaHeaders });
    }

    public async Task DisposeAsync()
    {
        _http.Dispose();
        await _app.DisposeAsync();
        await _kafka.DisposeAsync();
    }
}
