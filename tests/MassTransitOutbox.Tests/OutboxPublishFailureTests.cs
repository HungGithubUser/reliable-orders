using System.Collections.Concurrent;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace MassTransitOutbox.Tests;

// What should an outbox relay do with a message whose publish fails? Three strategies, run against the same two failures:
// a transient one (the publish of message 3 fails once, then works), a poison one (message 3 can never be published), and a
// broker outage (every publish fails, with a TimeoutException, for the first 6 passes).
// Outbox rows live in real PostgreSQL; the bus is MassTransit's in-memory transport; failures come from a publish filter.
public sealed class OutboxPublishFailureTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    NpgsqlDataSource _db = null!;

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        _db = NpgsqlDataSource.Create(_postgres.GetConnectionString());
        await using var cmd = _db.CreateCommand("""
            CREATE TABLE outbox (
                seq int PRIMARY KEY,
                processed_on timestamptz NULL,
                error text NULL,
                attempts int NOT NULL DEFAULT 0,
                parked bool NOT NULL DEFAULT false)
            """);
        await cmd.ExecuteNonQueryAsync();
    }

    public async Task DisposeAsync() { await _db.DisposeAsync(); await _postgres.DisposeAsync(); }

    public record OrderPlaced(int Seq);

    public enum Strategy { MarkProcessedWithError, StopAtFirstFailure, RetryThenPark, RetryThenParkMessageErrorsOnly }
    public enum Failure { TransientOnce, Poison, Outage }

    static class Faults { public static Failure Kind; public static int Seq; public static int Failures; public static int Pass; }

    sealed class FailingPublish<T> : IFilter<PublishContext<T>> where T : class
    {
        public Task Send(PublishContext<T> context, IPipe<PublishContext<T>> next)
        {
            if (Faults.Kind == Failure.Outage && Faults.Pass < 6)
            {
                Interlocked.Increment(ref Faults.Failures);
                throw new TimeoutException("broker unreachable (simulated)");
            }
            if (Faults.Kind != Failure.Outage && context.Message is OrderPlaced m && m.Seq == Faults.Seq
                && (Faults.Kind == Failure.Poison || Faults.Failures == 0))
            {
                Interlocked.Increment(ref Faults.Failures);
                throw new InvalidOperationException("publish failed (simulated)");
            }
            return next.Send(context);
        }
        public void Probe(ProbeContext context) { }
    }

    public sealed class Recorder : IConsumer<OrderPlaced>
    {
        public static readonly ConcurrentQueue<int> Received = new();
        public Task Consume(ConsumeContext<OrderPlaced> context) { Received.Enqueue(context.Message.Seq); return Task.CompletedTask; }
    }

    const int MaxAttempts = 3;

    // One relay pass over unprocessed rows, in order, inside one transaction.
    async Task PassAsync(Strategy strategy, IBus bus)
    {
        await using var conn = await _db.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        var rows = new List<(int Seq, int Attempts)>();
        await using (var select = new NpgsqlCommand("""
            SELECT seq, attempts FROM outbox WHERE processed_on IS NULL AND NOT parked
            ORDER BY seq LIMIT 100 FOR UPDATE SKIP LOCKED
            """, conn, tx))
        await using (var r = await select.ExecuteReaderAsync())
            while (await r.ReadAsync()) rows.Add((r.GetInt32(0), r.GetInt32(1)));

        foreach (var (seq, attempts) in rows)
        {
            try
            {
                await bus.Publish(new OrderPlaced(seq));
                await ExecAsync(conn, tx, "UPDATE outbox SET processed_on = now(), error = NULL WHERE seq = $1", seq);
            }
            catch (Exception ex)
            {
                if (strategy == Strategy.MarkProcessedWithError)
                {
                    // Record the error and move on: the row counts as processed and is never selected again.
                    await ExecAsync(conn, tx, "UPDATE outbox SET processed_on = now(), error = $2 WHERE seq = $1", seq, ex.Message);
                    continue;
                }
                if (strategy == Strategy.StopAtFirstFailure)
                    break;

                // A broker-level failure says nothing about this message: wait, without counting an attempt.
                if (strategy == Strategy.RetryThenParkMessageErrorsOnly && ex is TimeoutException)
                    break;                                            // retry the same row on the next pass

                // RetryThenPark: count the attempt; after MaxAttempts park the row and let the rest go on.
                if (attempts + 1 >= MaxAttempts)
                {
                    await ExecAsync(conn, tx, "UPDATE outbox SET attempts = attempts + 1, parked = true, error = $2 WHERE seq = $1", seq, ex.Message);
                    continue;
                }
                await ExecAsync(conn, tx, "UPDATE outbox SET attempts = attempts + 1, error = $2 WHERE seq = $1", seq, ex.Message);
                break;
            }
        }
        await tx.CommitAsync();
    }

    static async Task ExecAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, int seq, string? error = null)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.Parameters.AddWithValue(seq);
        if (error is not null) cmd.Parameters.AddWithValue(error);
        await cmd.ExecuteNonQueryAsync();
    }

    async Task<T> ScalarAsync<T>(string sql) { await using var c = _db.CreateCommand(sql); return (T)(await c.ExecuteScalarAsync())!; }

    [Theory]
    [InlineData(Strategy.MarkProcessedWithError, Failure.TransientOnce)]
    [InlineData(Strategy.StopAtFirstFailure, Failure.TransientOnce)]
    [InlineData(Strategy.RetryThenPark, Failure.TransientOnce)]
    [InlineData(Strategy.MarkProcessedWithError, Failure.Poison)]
    [InlineData(Strategy.StopAtFirstFailure, Failure.Poison)]
    [InlineData(Strategy.RetryThenPark, Failure.Poison)]
    [InlineData(Strategy.RetryThenParkMessageErrorsOnly, Failure.Poison)]
    [InlineData(Strategy.RetryThenPark, Failure.Outage)]
    [InlineData(Strategy.RetryThenParkMessageErrorsOnly, Failure.Outage)]
    public async Task Message_3_of_6_fails_to_publish(Strategy strategy, Failure failure)
    {
        Recorder.Received.Clear();
        Faults.Kind = failure; Faults.Seq = 3; Faults.Failures = 0; Faults.Pass = 0;
        await using (var insert = _db.CreateCommand("INSERT INTO outbox (seq) SELECT generate_series(1, 6)"))
            await insert.ExecuteNonQueryAsync();

        var services = new ServiceCollection();
        services.AddMassTransit(x =>
        {
            x.AddConsumer<Recorder>();
            x.UsingInMemory((context, cfg) => { cfg.UsePublishFilter(typeof(FailingPublish<>), context); cfg.ConfigureEndpoints(context); });
        });
        await using var provider = services.BuildServiceProvider();
        var busControl = provider.GetRequiredService<IBusControl>();
        await busControl.StartAsync();
        var bus = provider.GetRequiredService<IBus>();

        const int passes = 8;
        var deliveredAfterPass = new List<int>();
        for (var pass = 0; pass < passes; pass++)
        {
            Faults.Pass = pass;
            await PassAsync(strategy, bus);
            await Task.Delay(200);                                   // let the in-memory consumer catch up
            deliveredAfterPass.Add(Recorder.Received.Count);
        }

        var received = Recorder.Received.ToArray();
        var pending = (int)await ScalarAsync<long>("SELECT count(*) FROM outbox WHERE processed_on IS NULL AND NOT parked");
        var markedDoneWithError = (int)await ScalarAsync<long>("SELECT count(*) FROM outbox WHERE processed_on IS NOT NULL AND error IS NOT NULL");
        var parked = (int)await ScalarAsync<long>("SELECT count(*) FROM outbox WHERE parked");
        var never3 = !received.Contains(3);
        output.WriteLine($"{strategy}, {failure}: delivered order [{string.Join(",", received)}]; delivered after each of {passes} passes: {string.Join(",", deliveredAfterPass)}; "
            + $"still pending {pending}; marked processed with an error {markedDoneWithError}; parked {parked}; publish failures {Faults.Failures}; message 3 never delivered: {never3}");

        await busControl.StopAsync();

        switch (strategy, failure)
        {
            case (Strategy.MarkProcessedWithError, _):
                Assert.Equal(new[] { 1, 2, 4, 5, 6 }, received);    // 3 is gone, even when the failure was transient
                Assert.Equal(1, markedDoneWithError);
                Assert.Equal(0, pending);
                break;
            case (Strategy.StopAtFirstFailure, Failure.TransientOnce):
                Assert.Equal(new[] { 1, 2, 3, 4, 5, 6 }, received);
                break;
            case (Strategy.StopAtFirstFailure, Failure.Poison):
                Assert.Equal(new[] { 1, 2 }, received);              // 3 blocks everything behind it, on every pass
                Assert.Equal(4, pending);
                break;
            case (Strategy.RetryThenPark, Failure.Outage):
                Assert.Equal(new[] { 3, 4, 5, 6 }, received);       // the outage parked 1 and 2, which were never at fault
                Assert.Equal(2, parked);
                break;
            case (Strategy.RetryThenParkMessageErrorsOnly, Failure.Outage):
                Assert.Equal(new[] { 1, 2, 3, 4, 5, 6 }, received);
                Assert.Equal(0, parked);
                break;
            case (Strategy.RetryThenPark, Failure.TransientOnce):
                Assert.Equal(new[] { 1, 2, 3, 4, 5, 6 }, received);
                break;
            case (Strategy.RetryThenPark or Strategy.RetryThenParkMessageErrorsOnly, Failure.Poison):
                Assert.Equal(new[] { 1, 2, 4, 5, 6 }, received);    // 3 parked after MaxAttempts passes, then the rest flows
                Assert.Equal(1, parked);
                Assert.Equal(MaxAttempts, Faults.Failures);
                break;
        }
    }
}
