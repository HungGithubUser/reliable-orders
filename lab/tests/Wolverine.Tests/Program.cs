using Microsoft.Extensions.Hosting;

namespace Wolverine.Tests;

// The crash test runs this assembly as a child process: "dotnet Wolverine.Tests.dll crash-publisher <postgres> <amqp> <n>".
// It starts a durable-outbox host, prints "ready", waits for a line on stdin (the test stops RabbitMQ first), places
// n orders, prints "committed <n>" and then waits to be killed. The test runner (testhost) never calls Main.
public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        if (args.Length != 4 || args[0] != "crash-publisher") return 0;
        var (postgres, amqp, n) = (args[1], args[2], int.Parse(args[3]));

        using var host = Shop.BuildHost(postgres, amqp, SendMode.DurableOutbox);
        await host.StartAsync();
        Console.WriteLine("ready");
        Console.ReadLine();

        var committed = 0;
        for (var i = 0; i < n; i++)
        {
            await Shop.PlaceOrderAsync(host.Services, SendMode.DurableOutbox, Guid.NewGuid());
            committed++;
        }
        Console.WriteLine($"committed {committed}");

        await Task.Delay(Timeout.Infinite);  // killed by the test
        return 0;
    }
}
