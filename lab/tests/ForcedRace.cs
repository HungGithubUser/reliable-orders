using Confluent.Kafka;

namespace Orders.Tests;

/// <summary>Forces the rare timing: the first error comes between two batches, and the relay is then slow to start the next batch.
/// waitForReplacement=false is the test as it was: it meets the old producer again, which refuses the second error. true is the test as it is now.</summary>
public partial class ProducerFatalErrorTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Forced_race(bool waitForReplacement)
    {
        await RunAsync(false, async (publisher, log, _) =>
        {
            var order = Guid.NewGuid();
            await InsertAsync(order, 1);
            await WaitUntilAllPublishedAsync(log);
            await Task.Delay(500); // the relay is idle now

            IProducer<string, string>? broken = null;
            for (var round = 1; round <= 2; round++)
            {
                await using var conn = await infra.Db.OpenConnectionAsync();
                await using var slow = await conn.BeginTransactionAsync();
                await using (var hold = new Npgsql.NpgsqlCommand("select pg_advisory_xact_lock(x'6F7574626F78'::bigint)", conn, slow))
                    await hold.ExecuteNonQueryAsync(); // the relay's own lock: it cannot start a batch
                if (round == 2) await InsertAsync(order, 300);
                var release = Task.Run(async () => { await Task.Delay(1_000); await slow.CommitAsync(); });
                try
                {
                    if (waitForReplacement)
                        Assert.True(SpinWait.SpinUntil(() => !ReferenceEquals(ProducerOf(publisher), broken), TimeSpan.FromSeconds(20)), "The producer was not replaced");
                    Assert.Equal(!waitForReplacement && round == 2, ReferenceEquals(ProducerOf(publisher), broken));
                    broken = ProducerOf(publisher);
                    if (!waitForReplacement && round == 2) Assert.ThrowsAny<Xunit.Sdk.XunitException>(() => RaiseFatalError(broken)); // the old producer: refused
                    else RaiseFatalError(broken);
                }
                finally { await release; }
                await WaitUntilAllPublishedAsync(log);
            }
        });
    }
}
