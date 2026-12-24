using System.Diagnostics;
using Npgsql;
using RabbitMQ.Client;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Xunit;
using Xunit.Abstractions;

public class RunTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData("printed")]
#if HANDLER
    [InlineData("handler")]
#if RC
    [InlineData("handler-call")]
#endif
#endif
    public async Task Starts_and_sends(string mode)
    {
        await using var pg = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await using var rabbit = new RabbitMqBuilder("rabbitmq:4.1-alpine").Build();
        await Task.WhenAll(pg.StartAsync(), rabbit.StartAsync());
        await using var db = NpgsqlDataSource.Create(pg.GetConnectionString());
        await using (var c = db.CreateCommand("create table \"Orders\" (\"Id\" uuid primary key, \"PlacedAt\" timestamptz not null)")) await c.ExecuteNonQueryAsync();

        var psi = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in new[] { typeof(App).Assembly.Location, mode, pg.GetConnectionString(), rabbit.GetConnectionString() }) psi.ArgumentList.Add(a);
        using var p = Process.Start(psi)!;
        var o = p.StandardOutput.ReadToEndAsync(); var e = p.StandardError.ReadToEndAsync();
        if (!p.WaitForExit(120_000)) p.Kill(true);
        output.WriteLine($"=== {mode}: exit code {p.ExitCode}");
        output.WriteLine(string.Join("\n", ((await o) + "\nSTDERR\n" + (await e)).Split('\n').Take(120)));

        long rows; await using (var c = db.CreateCommand("select count(*) from \"Orders\"")) rows = (long)(await c.ExecuteScalarAsync())!;
        long messages = -1;
        await using var conn = await new ConnectionFactory { Uri = new Uri(rabbit.GetConnectionString()) }.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        try { messages = (await ch.QueueDeclarePassiveAsync("orders-placed")).MessageCount; } catch (Exception x) { output.WriteLine("queue: " + x.Message); }
        output.WriteLine($"=== {mode}: orders {rows}, messages in queue {messages}");
        Assert.Equal((0, 1L, 1L), (p.ExitCode, rows, messages));
    }
}
