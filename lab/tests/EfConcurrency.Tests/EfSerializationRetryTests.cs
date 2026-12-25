using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Reflection;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// Twenty handlers each reserve one unit of the same stock row (read, decide, write, commit) inside an explicit transaction
// at READ COMMITTED, REPEATABLE READ or SERIALIZABLE. Who fails with 40001, is anything lost, and does EF Core's
// EnableRetryOnFailure (default settings) turn the failures into a correct total when the whole unit is retried?
// Plus the trap (only the write retried) and a deadlock (40P01) between two transfers.
// An async barrier makes every handler read before any of them writes, on its first arrival only, with a 30 s timeout.
public sealed class EfSerializationRetryTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Handlers = 20;
    const int StartQuantity = 100;
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new StockDb(Cs, retry: false);
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    string Cs => _postgres.GetConnectionString();

    public sealed class Stock { public int Id { get; set; } public int Quantity { get; set; } }
    public sealed class Account { public int Id { get; set; } public int Balance { get; set; } }

    sealed class StockDb(string cs, bool retry) : DbContext
    {
        public DbSet<Stock> Stock => Set<Stock>();
        public DbSet<Account> Accounts => Set<Account>();
        protected override void OnConfiguring(DbContextOptionsBuilder b)
            => b.UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); });   // the defaults, no arguments
    }

    sealed class AsyncBarrier(int participants)
    {
        int _arrived;
        readonly TaskCompletionSource _all = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task SignalAndWait()
        {
            if (Interlocked.Increment(ref _arrived) == participants) _all.SetResult();
            return _all.Task.WaitAsync(TimeSpan.FromSeconds(30));   // fail, not hang, if a handler never arrives
        }
    }

    static PostgresException? Pg(Exception? e)
    {
        for (; e is not null; e = e.InnerException) if (e is PostgresException p) return p;
        return null;
    }

    static string Describe(Exception e)
    {
        var chain = new List<string>();
        for (var x = e; x is not null; x = x.InnerException) chain.Add(x.GetType().Name);
        var p = Pg(e);
        return string.Join(" <- ", chain) + (p is null ? "" : $" {p.SqlState} '{p.MessageText}' IsTransient={p.IsTransient}");
    }

    async Task<int> SeedStockAsync()
    {
        await using var db = new StockDb(Cs, retry: false);
        var s = new Stock { Quantity = StartQuantity };
        db.Stock.Add(s);
        await db.SaveChangesAsync();
        return s.Id;
    }

    async Task<int> QuantityAsync(int id)
    {
        await using var db = new StockDb(Cs, retry: false);
        return (await db.Stock.AsNoTracking().SingleAsync(s => s.Id == id)).Quantity;
    }

    void Versions()
    {
        static string V(Type t) => t.Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()!.InformationalVersion.Split('+')[0];
        output.WriteLine($"Versions: Npgsql {V(typeof(NpgsqlConnection))}, EF Core {V(typeof(DbContext))}, Npgsql EF provider {V(typeof(NpgsqlDbContextOptionsBuilderExtensions))}");
    }

    // 1. No retry strategy. Each handler: BEGIN at the isolation level, SELECT, (barrier), Quantity - 1, SaveChanges, COMMIT.
    [Theory]
    [InlineData(IsolationLevel.ReadCommitted)]
    [InlineData(IsolationLevel.RepeatableRead)]
    [InlineData(IsolationLevel.Serializable)]
    public async Task Concurrent_read_modify_write_in_an_explicit_transaction(IsolationLevel isolation)
    {
        Versions();
        var id = await SeedStockAsync();
        var barrier = new AsyncBarrier(Handlers);
        var errors = new ConcurrentQueue<string>();
        var committed = 0;
        string? firstMessage = null;
        var clock = Stopwatch.StartNew();

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            await using var db = new StockDb(Cs, retry: false);
            await using var tx = await db.Database.BeginTransactionAsync(isolation);
            var stock = await db.Stock.SingleAsync(s => s.Id == id);
            await barrier.SignalAndWait();
            stock.Quantity -= 1;
            var step = "SaveChanges";
            try
            {
                await db.SaveChangesAsync();
                step = "Commit";
                await tx.CommitAsync();
                Interlocked.Increment(ref committed);
            }
            catch (Exception e) { errors.Enqueue($"at {step}: {Describe(e)}"); firstMessage ??= e.Message; }
        })));

        var seconds = clock.Elapsed.TotalSeconds;
        var final = await QuantityAsync(id);
        var applied = StartQuantity - final;
        output.WriteLine($"{isolation}: {Handlers} handlers, {committed} committed, {errors.Count} threw, quantity {StartQuantity} -> {final}, lost updates {committed - applied}, {seconds:0.00} s");
        foreach (var g in errors.GroupBy(x => x)) output.WriteLine($"Error x{g.Count()}: {g.Key}");
        if (firstMessage is not null) output.WriteLine($"Outer message: {firstMessage}");

        if (isolation == IsolationLevel.ReadCommitted)
        {
            Assert.Empty(errors);
            Assert.Equal(Handlers, committed);
            Assert.Equal(StartQuantity - 1, final);                  // 19 lost, as in LostUpdateTests
        }
        else
        {
            Assert.Equal(committed, applied);                        // nothing lost
            Assert.Equal(1, committed);                              // everyone read before anyone wrote: one winner
            Assert.Equal(Handlers - 1, errors.Count);
            Assert.All(errors, e => Assert.Contains(" 40001 ", e));
        }
    }

    // 2 + 3. EnableRetryOnFailure() with defaults. First the explicit transaction without the strategy (refused), then the
    // whole unit (new context, BEGIN, read, decide, write, COMMIT) inside strategy.ExecuteAsync.
    [Theory]
    [InlineData(IsolationLevel.RepeatableRead)]
    [InlineData(IsolationLevel.Serializable)]
    public async Task Retrying_the_whole_unit_with_EnableRetryOnFailure_defaults(IsolationLevel isolation)
    {
        Versions();
        var id = await SeedStockAsync();

        // The refusal, and where it comes from.
        await using (var db = new StockDb(Cs, retry: true))
        {
            var strategy = (ExecutionStrategy)db.Database.CreateExecutionStrategy();
            output.WriteLine($"Strategy: {strategy.GetType().Name}, MaxRetryCount {strategy.MaxRetryCount}, MaxRetryDelay {strategy.MaxRetryDelay.TotalSeconds} s");
            Assert.Equal(6, strategy.MaxRetryCount);
            Assert.Equal(TimeSpan.FromSeconds(30), strategy.MaxRetryDelay);

            var step = "BeginTransaction";
            var e = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await using var tx = await db.Database.BeginTransactionAsync(isolation);
                step = "SingleAsync";
                var s = await db.Stock.SingleAsync(x => x.Id == id);
                step = "SaveChanges";
                s.Quantity -= 1;
                await db.SaveChangesAsync();
            });
            output.WriteLine($"Without ExecuteAsync: {step} threw {e.GetType().Name}: {e.Message}");
        }

        var barrier = new AsyncBarrier(Handlers);
        var attempts = new int[Handlers];
        var failures = new ConcurrentQueue<string>();
        var gaveUp = new ConcurrentQueue<string>();
        var finishedAt = new double[Handlers];
        var clock = Stopwatch.StartNew();

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(h => Task.Run(async () =>
        {
            await using var outer = new StockDb(Cs, retry: true);
            var strategy = outer.Database.CreateExecutionStrategy();   // one strategy per handler: it keeps the retry count
            var arrived = false;
            try
            {
                await strategy.ExecuteAsync(async () =>
                {
                    ++attempts[h];
                    await using var db = new StockDb(Cs, retry: true);   // a new context per attempt
                    await using var tx = await db.Database.BeginTransactionAsync(isolation);
                    var stock = await db.Stock.SingleAsync(s => s.Id == id);
                    if (!arrived) { arrived = true; await barrier.SignalAndWait(); }   // first arrival only
                    if (stock.Quantity <= 0) throw new InvalidOperationException("out of stock");
                    stock.Quantity -= 1;
                    var step = "SaveChanges";
                    try
                    {
                        await db.SaveChangesAsync();
                        step = "Commit";
                        await tx.CommitAsync();
                    }
                    catch (Exception e) { failures.Enqueue($"at {step}: {Describe(e)}"); throw; }
                });
            }
            catch (Exception e) { gaveUp.Enqueue(Describe(e)); }
            finishedAt[h] = clock.Elapsed.TotalSeconds;
        })));

        var seconds = clock.Elapsed.TotalSeconds;
        var final = await QuantityAsync(id);
        var succeeded = Handlers - gaveUp.Count;
        var dist = attempts.GroupBy(a => a).OrderBy(g => g.Key).Select(g => $"{g.Count()} handlers needed {g.Key}");
        output.WriteLine($"{isolation} + ExecuteAsync: {succeeded} of {Handlers} succeeded, {gaveUp.Count} gave up, quantity {StartQuantity} -> {final}, attempts total {attempts.Sum()}, retries {attempts.Sum() - Handlers}, max attempts {attempts.Max()}, {seconds:0.00} s");
        output.WriteLine($"Attempts per handler: {string.Join(", ", dist)}");
        output.WriteLine($"Handlers finished at (s): {string.Join(" ", finishedAt.Order().Select(t => t.ToString("0.00")))}");
        foreach (var g in failures.GroupBy(x => x)) output.WriteLine($"Failed attempt x{g.Count()}: {g.Key}");
        foreach (var g in gaveUp.GroupBy(x => x)) output.WriteLine($"Gave up x{g.Count()}: {g.Key}");

        Assert.Equal(StartQuantity - succeeded, final);              // every success applied once, nothing lost
        Assert.Equal(attempts.Sum() - Handlers, failures.Count - gaveUp.Count);   // each failure but the last of a giving-up handler was retried
        Assert.All(failures, f => Assert.Contains(" 40001 ", f));
        Assert.True(attempts.Max() <= 7);                            // 1 + MaxRetryCount
    }

    // 4. The trap: the read and the decision happen before the strategy; only BEGIN, SaveChanges and COMMIT are retried.
    [Fact]
    public async Task Retrying_only_the_write_at_serializable_still_loses_updates()
    {
        var id = await SeedStockAsync();
        var barrier = new AsyncBarrier(Handlers);
        var attempts = 0;
        var succeeded = 0;
        var failures = new ConcurrentQueue<string>();
        var gaveUp = new ConcurrentQueue<string>();
        var clock = Stopwatch.StartNew();

        await Task.WhenAll(Enumerable.Range(0, Handlers).Select(_ => Task.Run(async () =>
        {
            await using var db = new StockDb(Cs, retry: true);
            var stock = await db.Stock.SingleAsync(s => s.Id == id);   // outside the transaction
            await barrier.SignalAndWait();                              // all 20 have read 100
            stock.Quantity -= 1;                                        // decided outside the transaction
            try
            {
                await db.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
                {
                    Interlocked.Increment(ref attempts);
                    await using var tx = await db.Database.BeginTransactionAsync(IsolationLevel.Serializable);
                    try { await db.SaveChangesAsync(); await tx.CommitAsync(); }
                    catch (Exception e) { failures.Enqueue(Describe(e)); throw; }
                });
                Interlocked.Increment(ref succeeded);
            }
            catch (Exception e) { gaveUp.Enqueue(Describe(e)); }
        })));

        var seconds = clock.Elapsed.TotalSeconds;
        var final = await QuantityAsync(id);
        output.WriteLine($"Write-only retry, Serializable: {succeeded} of {Handlers} succeeded, {gaveUp.Count} gave up, attempts {attempts}, failed attempts {failures.Count}, quantity {StartQuantity} -> {final}, lost updates {succeeded - (StartQuantity - final)}, {seconds:0.00} s");
        foreach (var g in failures.GroupBy(x => x)) output.WriteLine($"Failed attempt x{g.Count()}: {g.Key}");
        foreach (var g in gaveUp.GroupBy(x => x)) output.WriteLine($"Gave up x{g.Count()}: {g.Key}");

        Assert.True(succeeded >= 1);
        Assert.Equal(StartQuantity - 1, final);                      // every handler that succeeded wrote 99
        Assert.Equal(succeeded + failures.Count, attempts);          // every attempt either committed or failed
    }

    // 5. A deadlock: two transfers between the same two accounts, in opposite order, at READ COMMITTED, each inside
    // strategy.ExecuteAsync. The barrier (first arrival only) makes each hold its first row lock before taking the second.
    [Fact]
    public async Task Opposite_order_transfers_deadlock_and_the_strategy_retries_the_victim()
    {
        const int Rounds = 5;
        await using (var seed = new StockDb(Cs, retry: false))
        {
            seed.Accounts.AddRange(new Account { Id = 1, Balance = 1000 }, new Account { Id = 2, Balance = 1000 });
            await seed.SaveChangesAsync();
        }
        string deadlockTimeout;
        await using (var db = new StockDb(Cs, retry: false))
            deadlockTimeout = await db.Database.SqlQueryRaw<string>("SELECT current_setting('deadlock_timeout') AS \"Value\"").SingleAsync();

        var failures = new ConcurrentQueue<string>();
        var gaveUp = new ConcurrentQueue<string>();
        var attempts = 0;
        var roundSeconds = new List<double>();
        for (var round = 0; round < Rounds; round++)
        {
            var barrier = new AsyncBarrier(2);
            var clock = Stopwatch.StartNew();
            await Task.WhenAll(new[] { (from: 1, to: 2), (from: 2, to: 1) }.Select(t => Task.Run(async () =>
            {
                await using var outer = new StockDb(Cs, retry: true);
                var arrived = false;
                try
                {
                    await outer.Database.CreateExecutionStrategy().ExecuteAsync(async () =>
                    {
                        Interlocked.Increment(ref attempts);
                        await using var db = new StockDb(Cs, retry: true);
                        await using var tx = await db.Database.BeginTransactionAsync();
                        var step = "first UPDATE";
                        try
                        {
                            await db.Accounts.Where(a => a.Id == t.from).ExecuteUpdateAsync(u => u.SetProperty(a => a.Balance, a => a.Balance - 10));
                            if (!arrived) { arrived = true; await barrier.SignalAndWait(); }   // first arrival only
                            step = "second UPDATE";
                            await db.Accounts.Where(a => a.Id == t.to).ExecuteUpdateAsync(u => u.SetProperty(a => a.Balance, a => a.Balance + 10));
                            step = "Commit";
                            await tx.CommitAsync();
                        }
                        catch (Exception e) { failures.Enqueue($"at {step}: {Describe(e)}"); throw; }
                    });
                }
                catch (Exception e) { gaveUp.Enqueue(Describe(e)); }
            })));
            roundSeconds.Add(clock.Elapsed.TotalSeconds);
        }

        int b1, b2;
        await using (var db = new StockDb(Cs, retry: false))
        {
            b1 = (await db.Accounts.AsNoTracking().SingleAsync(a => a.Id == 1)).Balance;
            b2 = (await db.Accounts.AsNoTracking().SingleAsync(a => a.Id == 2)).Balance;
        }
        output.WriteLine($"Deadlock: {Rounds} rounds x 2 transfers, attempts {attempts}, failed attempts {failures.Count}, gave up {gaveUp.Count}, balances {b1} + {b2} = {b1 + b2}, deadlock_timeout {deadlockTimeout}");
        output.WriteLine($"Round times (s): {string.Join(" ", roundSeconds.Select(s => s.ToString("0.00")))}");
        foreach (var g in failures.GroupBy(x => x)) output.WriteLine($"Failed attempt x{g.Count()}: {g.Key}");
        foreach (var g in gaveUp.GroupBy(x => x)) output.WriteLine($"Gave up x{g.Count()}: {g.Key}");

        Assert.Empty(gaveUp);
        Assert.Equal(1000, b1);                                      // every transfer applied once in each direction
        Assert.Equal(1000, b2);
        Assert.True(failures.Count >= Rounds);                       // at least one victim per round
        Assert.All(failures, f => Assert.Contains(" 40P01 ", f));
        Assert.Equal(2 * Rounds + failures.Count, attempts);         // every failed attempt was retried
    }
}
