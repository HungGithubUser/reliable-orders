using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Npgsql;
using Orders.Api.Application;
using Orders.Api.Domain;
using Orders.Api.Infrastructure;
using Orders.Api.Messaging;
using Orders.Api.ReadModel;

var builder = WebApplication.CreateBuilder(args);

var kafka = builder.Configuration.GetSection("Kafka").Get<KafkaOptions>() ?? new KafkaOptions();
builder.Services.AddSingleton(kafka);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(builder.Configuration.GetConnectionString("Postgres")!));
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<Schema>();
builder.Services.AddSingleton<EventStore>();
builder.Services.AddSingleton<OrderCommands>();
builder.Services.AddSingleton<OrderSummaryProjector>();
builder.Services.AddSingleton<DeadLetterReplayer>();
builder.Services.AddSingleton<IMessagePublisher, KafkaPublisher>();
builder.Services.AddSingleton(builder.Configuration.GetSection("Outbox").Get<OutboxRelayOptions>() ?? new OutboxRelayOptions());
builder.Services.AddHostedService<OutboxRelay>();
builder.Services.AddSingleton<OutboxCleanup>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<OutboxCleanup>());
builder.Services.AddHostedService<OrderEventsConsumer>();
builder.Services.AddSingleton(builder.Configuration.GetSection("Monitoring").Get<ReliabilityMonitorOptions>() ?? new ReliabilityMonitorOptions());
builder.Services.AddSingleton<ReliabilityMonitor>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<ReliabilityMonitor>());
builder.Services.AddSingleton<ConsumerLagMonitor>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<ConsumerLagMonitor>());
builder.Services.AddHealthChecks()
    .AddCheck<ReliabilityMonitor>("messaging", tags: ["ready"])
    .AddCheck<ConsumerLagMonitor>("consumer", tags: ["ready"]);
builder.Services.AddProblemDetails();

var app = builder.Build();

await app.Services.GetRequiredService<Schema>().EnsureAsync();
try
{
    await KafkaTopics.EnsureAsync(kafka);
}
catch (KafkaException ex) when (ex is not CreateTopicsException) // not a refusal: the broker cannot be reached
{
    app.Logger.LogWarning(ex, "Kafka is unavailable; starting anyway. Orders wait in the outbox, and the publisher creates the topic later");
}

app.UseExceptionHandler(errors => errors.Run(async context =>
{
    var error = context.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>()?.Error;
    var (status, title) = error switch
    {
        DomainException e => (StatusCodes.Status409Conflict, e.Message),
        ConcurrencyException => (StatusCodes.Status409Conflict, "The order was changed concurrently, please retry"),
        BadHttpRequestException e => (e.StatusCode, "The request could not be read"), // ASP.NET Core throws it in Development; elsewhere it answers 400 itself
        _ => (StatusCodes.Status500InternalServerError, "Unexpected error"),
    };
    await Results.Problem(title: title, statusCode: status).ExecuteAsync(context);
}));

// The client chooses the order id, so a retried POST (timeout, lost response) is a safe no-op.
app.MapPut("/orders/{id:guid}", async (Guid id, PlaceOrder body, OrderCommands commands, CancellationToken ct) =>
{
    await commands.PlaceAsync(id, body.CustomerId, body.Amount, ct);
    return Results.Accepted($"/orders/{id}");
});

app.MapPost("/orders/{id:guid}/payment", async (Guid id, PayOrder body, OrderCommands commands, CancellationToken ct) =>
{
    await commands.PayAsync(id, body.PaymentId, ct);
    return Results.Accepted($"/orders/{id}");
});

app.MapPost("/orders/{id:guid}/cancellation", async (Guid id, CancelOrder body, OrderCommands commands, CancellationToken ct) =>
{
    await commands.CancelAsync(id, body.Reason, ct);
    return Results.Accepted($"/orders/{id}");
});

// Read side: eventually consistent, built from Kafka by OrderEventsConsumer.
app.MapGet("/orders/{id:guid}", async (Guid id, OrderSummaryProjector readModel, CancellationToken ct) =>
    await readModel.GetAsync(id, ct) is { } summary ? Results.Ok(summary) : Results.NotFound());

// Operations: parked messages of one order (the Kafka key). In a real service, put these behind admin authorization.
app.MapGet("/admin/dead-letters/{key}", async (string key, DeadLetterReplayer replayer, CancellationToken ct) =>
    Results.Ok(await replayer.ListOpenAsync(key, ct)));

app.MapPost("/admin/dead-letters/{key}/replay", async (string key, DeadLetterReplayer replayer, CancellationToken ct) =>
{
    var result = await replayer.ReplayAsync(key, ct);
    return result.Error is null ? Results.Ok(result) : Results.Conflict(result); // 409: stopped at a message that still fails
});

app.MapPost("/admin/dead-letters/messages/{messageId:guid}/skip", async (Guid messageId, DeadLetterReplayer replayer, CancellationToken ct) =>
    await replayer.SkipAsync(messageId, ct) ? Results.NoContent() : Results.NotFound());

// Liveness only says the process runs: restarting pods does not fix a database or broker outage.
// Readiness reports the messaging numbers: 503 when the database cannot be read or is read-only, 200 with "Degraded" when events are late or
// stopped leaving the service, parked rows or dead letters wait, or the consumer is stuck. The same numbers are on the "Orders.Reliability" meter; add an exporter to collect them.
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready"),
    ResponseWriter = (context, report) => context.Response.WriteAsJsonAsync(new
    {
        status = report.Status.ToString(),
        checks = report.Entries.Select(e => new { name = e.Key, status = e.Value.Status.ToString(), e.Value.Description, e.Value.Data }),
    }),
});

app.Run();

public sealed record PlaceOrder(string CustomerId, decimal Amount);
public sealed record PayOrder(string PaymentId);
public sealed record CancelOrder(string Reason);

public partial class Program;
