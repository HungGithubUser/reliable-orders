using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// An order and its outbox message saved in one explicit transaction, with Npgsql's retrying execution strategy
// (EnableRetryOnFailure). The first attempt hits a real transient failure: an interceptor terminates the context's own
// PostgreSQL backend just before the outbox insert, so the connection dies mid-transaction.
public sealed class RetryingStrategyTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new OutboxDb(_postgres.GetConnectionString(), null);
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    public sealed class Order { public Guid Id { get; set; } public string Customer { get; set; } = ""; }
    public sealed class OutboxMessage { public long Id { get; set; } public Guid OrderId { get; set; } public string Type { get; set; } = ""; }

    sealed class OutboxDb(string cs, IInterceptor? interceptor) : DbContext
    {
        public DbSet<Order> Orders => Set<Order>();
        public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
        protected override void OnConfiguring(DbContextOptionsBuilder b)
        {
            b.UseNpgsql(cs, o => o.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(200), errorCodesToAdd: null));
            if (interceptor is not null) b.AddInterceptors(interceptor);
        }
    }

    // Kills the connection's own backend the first time an INSERT into the outbox is about to run.
    sealed class KillBeforeFirstOutboxInsert(string cs) : DbCommandInterceptor
    {
        public int OutboxInsertCommands, Kills;
        public override async ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command, CommandEventData eventData, InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            if (command.CommandText.Contains("INSERT INTO \"Outbox\"") && Interlocked.Increment(ref OutboxInsertCommands) == 1)
            {
                var pid = ((NpgsqlConnection)command.Connection!).ProcessID;
                await using var admin = new NpgsqlConnection(cs);
                await admin.OpenAsync(cancellationToken);
                await using var kill = new NpgsqlCommand($"select pg_terminate_backend({pid}, 5000)", admin);   // waits until the backend has exited
                await kill.ExecuteScalarAsync(cancellationToken);
                Kills++;
            }
            return result;
        }
    }

    async Task<(int Orders, int Outbox, int Orphans)> CountAsync(string customer)
    {
        await using var db = new OutboxDb(_postgres.GetConnectionString(), null);
        var orders = await db.Orders.Where(o => o.Customer == customer).Select(o => o.Id).ToListAsync();
        var outbox = await db.Outbox.Where(m => m.Type == customer).Select(m => m.OrderId).ToListAsync();
        return (orders.Count, outbox.Count, outbox.Count(id => !orders.Contains(id)));
    }

    [Fact]
    public async Task An_explicit_transaction_without_the_strategy_wrapper_is_refused()
    {
        await using var db = new OutboxDb(_postgres.GetConnectionString(), null);
        var ex = await Record.ExceptionAsync(async () =>
        {
            await using var tx = await db.Database.BeginTransactionAsync();
            db.Orders.Add(new Order { Id = Guid.NewGuid(), Customer = "no-wrapper" });
            await db.SaveChangesAsync();
            await tx.CommitAsync();
        });
        output.WriteLine($"without the wrapper: {ex?.GetType().Name}: {ex?.Message}");
        Assert.IsType<InvalidOperationException>(ex);
    }

    public enum Attempt { ReuseTheTrackedContext, ClearTheChangeTrackerFirst }

    [Theory]
    [InlineData(Attempt.ReuseTheTrackedContext)]
    [InlineData(Attempt.ClearTheChangeTrackerFirst)]
    public async Task A_transient_failure_mid_transaction_and_the_retried_block(Attempt attempt)
    {
        var customer = $"c-{attempt}-{Guid.NewGuid():N}"[..40];
        var killer = new KillBeforeFirstOutboxInsert(_postgres.GetConnectionString());
        await using var db = new OutboxDb(_postgres.GetConnectionString(), killer);
        var attempts = 0;

        var strategy = db.Database.CreateExecutionStrategy();
        await strategy.ExecuteAsync(async () =>
        {
            attempts++;
            if (attempt == Attempt.ClearTheChangeTrackerFirst) db.ChangeTracker.Clear();
            await using var tx = await db.Database.BeginTransactionAsync();
            var order = new Order { Id = Guid.NewGuid(), Customer = customer };
            db.Orders.Add(order);
            await db.SaveChangesAsync();                                     // the order row, inside the transaction
            db.Outbox.Add(new OutboxMessage { OrderId = order.Id, Type = customer });
            await db.SaveChangesAsync();                                     // the outbox row: the connection is killed here, once
            await tx.CommitAsync();
        });

        var (orders, outbox, orphans) = await CountAsync(customer);
        var tracked = db.ChangeTracker.Entries().Select(e => $"{e.Entity.GetType().Name}:{e.State}");
        output.WriteLine($"{attempt}: attempts {attempts}, connection kills {killer.Kills}, outbox INSERT commands {killer.OutboxInsertCommands}; in the database: {orders} order(s), {outbox} outbox message(s), {orphans} pointing at an order that does not exist; tracked afterwards: {string.Join(", ", tracked)}");

        Assert.Equal(2, attempts);
        Assert.Equal(1, orders);
        if (attempt == Attempt.ClearTheChangeTrackerFirst) { Assert.Equal(1, outbox); Assert.Equal(0, orphans); }
    }
}
