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
        public async Task Handle(OrderPlaced message, Db db)
        {
            await using var conn = new NpgsqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand("insert into handled (order_id, kind, by) values ($1, $2, 'wolverine')", conn)
                { Parameters = { new() { Value = message.OrderId }, new() { Value = message.Kind ?? "(null)" } } };
            await cmd.ExecuteNonQueryAsync();
        }
    }

    public enum Setup { DefaultDeadLetterQueue, Interop, NoInterop }

    public static class New
    {
        public static IHost Build(string pg, string amqp, Setup setup, ILoggerProvider logs)
        {
            var b = Host.CreateApplicationBuilder();
            b.Logging.ClearProviders().AddProvider(logs).SetMinimumLevel(LogLevel.Information);
            b.Services.AddSingleton(new Db(pg));
            b.UseWolverine(o =>
            {
                o.ServiceName = "orders-new";
                o.ApplicationAssembly = typeof(New).Assembly;
                o.UseRuntimeCompilation();
                // Only the new handler: Wolverine's naming rules could also pick up the old consumer class.
                o.Discovery.DisableConventionalDiscovery().IncludeType<OrderPlacedHandler>();
                o.PersistMessagesWithPostgresql(pg, "wolverine");
                var rabbit = o.UseRabbitMq(new Uri(amqp)).AutoProvision();
                if (setup != Setup.DefaultDeadLetterQueue) rabbit.DisableDeadLetterQueueing();
                var listener = o.ListenToRabbitQueue(OldService.V8.Queue).UseDurableInbox().DefaultIncomingMessage<OrderPlaced>();
                if (setup != Setup.NoInterop) listener.UseMassTransitInterop();
            });
            return b.Build();
        }
    }
}
