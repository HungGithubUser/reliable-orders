using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace D43b.EfFrozen;

// Question B1. One SaveChanges with everything at its default, on a PostgreSQL that is frozen (docker pause) from before the
// call until after it. Two contexts, retry on and off, share the server and the freeze; each has its own warm pool.
public sealed class FrozenSaveTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").WithName($"d43b-postgres-{Guid.NewGuid():N}")
        .WithCreateParameterModifier(p => p.HostConfig.NanoCPUs = 200_000_000).Build();
    public Task InitializeAsync() => _postgres.StartAsync();
    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    public sealed class Payment { public Guid Id { get; set; } public string Reference { get; set; } = ""; }

    // Every attempt opens the connection first.
    sealed class Attempts : DbConnectionInterceptor
    {
        public Stopwatch Clock = new();
        public readonly ConcurrentQueue<string> Opened = new();
        public override ValueTask<InterceptionResult> ConnectionOpeningAsync(DbConnection c, ConnectionEventData e, InterceptionResult r, CancellationToken ct = default)
        { if (Clock.IsRunning) Opened.Enqueue($"{Clock.Elapsed.TotalSeconds:0.0}"); return ValueTask.FromResult(r); }
    }

    sealed class PaymentsDb(string cs, bool retry, Attempts log) : DbContext
    {
        public DbSet<Payment> Payments => Set<Payment>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) =>
            b.UseNpgsql(cs, o => { if (retry) o.EnableRetryOnFailure(); }).AddInterceptors(log);
    }

    async Task<(double Seconds, Exception? Error)> SaveAsync(bool retry, Attempts log)
    {
        // ApplicationName only gives each case its own pool. Timeouts are the defaults: Command Timeout 30, Timeout 15.
        var cs = new NpgsqlConnectionStringBuilder(_postgres.GetConnectionString()) { ApplicationName = $"retry-{retry}" }.ConnectionString;
        await using var db = new PaymentsDb(cs, retry, log);
        db.Payments.Add(new Payment { Id = Guid.NewGuid(), Reference = "x" });
        var clock = Stopwatch.StartNew();
        var error = await Record.ExceptionAsync(() => db.SaveChangesAsync());
        return (clock.Elapsed.TotalSeconds, error);
    }

    static string Chain(Exception? e) => e is null ? "no exception" : e.GetType().Name + (e.InnerException is null ? "" : " <- " + Chain(e.InnerException));

    [Fact]
    public async Task One_SaveChanges_on_a_frozen_server()
    {
        Attempts on = new(), off = new();
        await using (var db = new PaymentsDb(_postgres.GetConnectionString(), false, new())) await db.Database.EnsureCreatedAsync();
        await SaveAsync(true, on);   // warm-up of model, code and pool
        await SaveAsync(false, off);
        var healthy = await SaveAsync(true, on);

        await _postgres.PauseAsync();
        on.Clock.Start(); off.Clock.Start();
        var withRetry = SaveAsync(true, on);
        var withoutRetry = SaveAsync(false, off);
        await Task.WhenAll(withRetry, withoutRetry).WaitAsync(TimeSpan.FromMinutes(12));
        await _postgres.UnpauseAsync();
        var (a, b) = (await withRetry, await withoutRetry);

        output.WriteLine($"RESULT retry on, healthy: {healthy.Seconds:0.00} s, {Chain(healthy.Error)}");
        output.WriteLine($"RESULT retry on, frozen: {a.Seconds:0.0} s, {Chain(a.Error)}; {on.Opened.Count} attempts, started at {string.Join(" / ", on.Opened)} s");
        output.WriteLine($"RESULT retry off, frozen: {b.Seconds:0.0} s, {Chain(b.Error)}; {off.Opened.Count} attempts");

        Assert.Null(healthy.Error);
        Assert.InRange(healthy.Seconds, 0, 1);
        Assert.IsType<RetryLimitExceededException>(a.Error);
        Assert.Equal(7, on.Opened.Count);
        Assert.InRange(a.Seconds, 205, 211);
        // Predicted DbUpdateException; the first trial showed that EF wraps it once more ("likely due to a transient failure").
        Assert.IsType<DbUpdateException>(Assert.IsType<InvalidOperationException>(b.Error).InnerException);
        Assert.Single(off.Opened);
        Assert.InRange(b.Seconds, 59, 62);
    }
}
