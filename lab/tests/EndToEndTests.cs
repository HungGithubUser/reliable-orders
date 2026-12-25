using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Orders.Api.ReadModel;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class EndToEndTests(Infrastructure infra) : IAsyncLifetime
{
    private WebApplicationFactory<Program> _app = null!;
    private HttpClient _http = null!;

    public Task InitializeAsync()
    {
        var kafka = infra.NewKafkaOptions();
        _app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        });
        _http = _app.CreateClient();
        return Task.CompletedTask;
    }

    [Fact]
    public async Task Order_flows_from_command_through_outbox_and_Kafka_into_the_read_model()
    {
        var id = Guid.NewGuid();

        var placed = await _http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-42", amount = 99.5m });
        Assert.Equal(HttpStatusCode.Accepted, placed.StatusCode);

        // A client retry after a timeout must not create a second order.
        var retried = await _http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-42", amount = 99.5m });
        Assert.Equal(HttpStatusCode.Accepted, retried.StatusCode);

        var paid = await _http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-7" });
        Assert.Equal(HttpStatusCode.Accepted, paid.StatusCode);

        var summary = await EventuallyAsync(id, s => s.Status == "Paid");
        Assert.Equal("c-42", summary.CustomerId);
        Assert.Equal(99.5m, summary.Amount);
        Assert.Equal(2, await infra.CountAsync("select count(*) from events where stream_id = $1", id));
    }

    [Fact]
    public async Task Conflicting_commands_return_409()
    {
        var id = Guid.NewGuid();
        await _http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m });
        await _http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-1" });

        var cancel = await _http.PostAsJsonAsync($"/orders/{id}/cancellation", new { reason = "too late" });
        Assert.Equal(HttpStatusCode.Conflict, cancel.StatusCode);
    }

    [Fact]
    public async Task A_payment_without_an_id_does_not_pay_the_order()
    {
        var id = Guid.NewGuid();
        await _http.PutAsJsonAsync($"/orders/{id}", new { customerId = "c-1", amount = 10m });

        var empty = await _http.PostAsJsonAsync($"/orders/{id}/payment", new { });
        var real = await _http.PostAsJsonAsync($"/orders/{id}/payment", new { paymentId = "pay-1" });

        Assert.Equal((HttpStatusCode.Conflict, HttpStatusCode.Accepted), (empty.StatusCode, real.StatusCode));
    }

    [Fact]
    public async Task Text_that_PostgreSQL_cannot_store_is_the_clients_error()
    {
        var placed = await _http.PutAsJsonAsync($"/orders/{Guid.NewGuid()}", new { customerId = "c-\01", amount = 10m });
        Assert.Equal(HttpStatusCode.Conflict, placed.StatusCode); // a 500 would tell the client to try again
    }

    private async Task<OrderSummary> EventuallyAsync(Guid id, Func<OrderSummary, bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var response = await _http.GetAsync($"/orders/{id}");
            if (response.IsSuccessStatusCode)
            {
                var summary = (await response.Content.ReadFromJsonAsync<OrderSummary>())!;
                if (condition(summary)) return summary;
            }
            await Task.Delay(200);
        }
        throw new TimeoutException($"Read model for order {id} did not reach the expected state in time");
    }

    public async Task DisposeAsync()
    {
        _http.Dispose();
        await _app.DisposeAsync();
    }
}
