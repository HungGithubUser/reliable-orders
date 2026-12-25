using System.Net;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;

namespace Orders.Tests;

[Collection(nameof(InfrastructureCollection))]
public class BadRequestTests(Infrastructure infra)
{
    /// <summary>In Development ASP.NET Core throws for such a body instead of answering 400, and the error handler made that a 500.</summary>
    [Theory]
    [InlineData("Development", "{ not json")]
    [InlineData("Development", """{"customerId":"c-1","amount":"a lot"}""")]
    [InlineData("Production", "{ not json")]
    public async Task A_body_that_cannot_be_read_is_the_clients_fault(string environment, string body)
    {
        var kafka = infra.NewKafkaOptions();
        await using var app = new WebApplicationFactory<Program>().WithWebHostBuilder(web =>
        {
            web.UseEnvironment(environment);
            web.UseSetting("ConnectionStrings:Postgres", infra.PostgresConnectionString);
            web.UseSetting("Kafka:BootstrapServers", kafka.BootstrapServers);
            web.UseSetting("Kafka:Topic", kafka.Topic);
            web.UseSetting("Kafka:ConsumerGroup", kafka.ConsumerGroup);
        });
        var response = await app.CreateClient().PutAsync($"/orders/{Guid.NewGuid()}", new StringContent(body, Encoding.UTF8, "application/json"));
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }
}
