using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Shop;
using Wolverine;
using Wolverine.Postgresql;
using Wolverine.RabbitMQ;

namespace NewService
{
    public sealed record Db(string ConnectionString);

    public sealed class OrderPlacedHandler
    {
        public async Task Handle(OrderPlaced message, Db db, ILogger<OrderPlacedHandler> log)
        {
            if (message.Kind is null) log.LogError("empty message");
            if (message.Kind == "poison") throw new InvalidOperationException("permanent fault");

            await using var connection = new NpgsqlConnection(db.ConnectionString);
            await connection.OpenAsync();
            await using var insert = new NpgsqlCommand("insert into handled (order_id, kind, by) values ($1, $2, 'wolverine')", connection)
            {
                // An empty message must be visible in the results, so a missing kind is stored and not refused.
                Parameters = { new() { Value = message.OrderId }, new() { Value = message.Kind ?? "(null)" } },
            };
            await insert.ExecuteNonQueryAsync();
        }
    }

    public enum Setup { Interop, WithoutInterop, DefaultDeadLetterQueue, WithoutStorage, WithoutStorageAndDeadLetterQueue }

    public static class WolverineHost
    {
        public const string DeadLetters = "orders-dead-letters";

        public static IHost Build(string postgres, string rabbitMq, Setup setup, ILoggerProvider logs)
        {
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders().AddProvider(logs).SetMinimumLevel(LogLevel.Warning);
            builder.Services.AddSingleton(new Db(postgres));
            builder.UseWolverine(options =>
            {
                options.ServiceName = "orders-new";
                options.ApplicationAssembly = typeof(WolverineHost).Assembly;
                options.UseRuntimeCompilation();
                // Only the new handler: Wolverine's naming rules could also pick up the old consumer class.
                options.Discovery.DisableConventionalDiscovery().IncludeType<OrderPlacedHandler>();
                var storage = setup is not (Setup.WithoutStorage or Setup.WithoutStorageAndDeadLetterQueue);
                if (storage) options.PersistMessagesWithPostgresql(postgres, "wolverine");

                var rabbit = options.UseRabbitMq(new Uri(rabbitMq)).AutoProvision();
                // Without one of these two Wolverine declares the queue with a dead-letter exchange, which the v8 queue lacks.
                // Prefer the second: the first loses a message that fails when there is no message storage.
                if (setup == Setup.WithoutStorageAndDeadLetterQueue) rabbit.CustomizeDeadLetterQueueing(new DeadLetterQueue("wolverine-dead-letter-queue", DeadLetterQueueMode.InteropFriendly));
                else if (setup != Setup.DefaultDeadLetterQueue)
                    rabbit.CustomizeDeadLetterQueueing(new DeadLetterQueue(DeadLetters, DeadLetterQueueMode.InteropFriendly));

                var listener = options.ListenToRabbitQueue(OldService.V8.Queue).DefaultIncomingMessage<OrderPlaced>();
                if (storage) listener.UseDurableInbox();
                // Without this line the handler gets an empty message.
                if (setup != Setup.WithoutInterop) listener.UseMassTransitInterop();
            });
            return builder.Build();
        }
    }
}
