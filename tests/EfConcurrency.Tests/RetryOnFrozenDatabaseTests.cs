using System.Diagnostics;
using System.Collections.Concurrent;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Npgsql;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// EF Core's EnableRetryOnFailure against a PostgreSQL that stops answering (docker pause) during SaveChanges, and comes
// back while EF is retrying. One INSERT, no explicit transaction. The first attempt's INSERT reaches the frozen server and
// times out on the client (Npgsql marks that transient); EF retries. Does the row end up twice, and what does the caller see?
// Command Timeout=3 and Timeout=3 keep it short: on a frozen server one attempt takes about Command Timeout + 2 x Timeout.
public sealed class RetryOnFrozenDatabaseTests(ITestOutputHelper output) : IAsyncLifetime
{
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new PaymentsDb(Cs);
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    string Cs => _postgres.GetConnectionString() + ";Command Timeout=3;Timeout=3";

    public sealed class PaymentWithDbKey { public int Id { get; set; } public string Reference { get; set; } = ""; }
    public sealed class PaymentWithClientKey { public Guid Id { get; set; } public string Reference { get; set; } = ""; }

    // Records each attempt: when a command starts, and when a command or a connection open fails.
    public sealed class AttemptLog : IDbCommandInterceptor, IDbConnectionInterceptor, IDbTransactionInterceptor
    {
        public readonly Stopwatch Clock = new();
        public readonly ConcurrentQueue<string> Lines = new();
        public Func<Task>? BeforeFirstCommit;   // used to freeze the server exactly when COMMIT is sent
        public void Add(string s) => Lines.Enqueue($"{s}@{Clock.Elapsed.TotalSeconds:0.0}s");
        public ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<DbDataReader> r, CancellationToken ct = default)
        { Add(c.CommandText.TrimStart().Split(" ")[0]); return ValueTask.FromResult(r); }
        public ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand c, CommandEventData e, InterceptionResult<int> r, CancellationToken ct = default)
        { Add(c.CommandText.TrimStart().Split(" ")[0]); return ValueTask.FromResult(r); }
        public Task CommandFailedAsync(DbCommand c, CommandErrorEventData e, CancellationToken ct = default)
        { Add("command failed " + e.Exception.GetType().Name); return Task.CompletedTask; }
        public ValueTask<InterceptionResult<DbTransaction>> TransactionStartingAsync(DbConnection c, TransactionStartingEventData e, InterceptionResult<DbTransaction> r, CancellationToken ct = default)
        { Add("BEGIN"); return ValueTask.FromResult(r); }
        public ValueTask<InterceptionResult> TransactionCommittingAsync(DbTransaction t, TransactionEventData e, InterceptionResult r, CancellationToken ct = default)
        {
            Add("COMMIT");
            var freeze = Interlocked.Exchange(ref BeforeFirstCommit, null);
            return freeze is null ? ValueTask.FromResult(r) : FreezeThen(freeze, r);
        }
        static async ValueTask<InterceptionResult> FreezeThen(Func<Task> freeze, InterceptionResult r) { await freeze(); return r; }
        public Task TransactionFailedAsync(DbTransaction t, TransactionErrorEventData e, CancellationToken ct = default)
        { Add($"{e.Action} failed {e.Exception.GetType().Name}"); return Task.CompletedTask; }
        public ValueTask<InterceptionResult> ConnectionOpeningAsync(DbConnection c, ConnectionEventData e, InterceptionResult r, CancellationToken ct = default)
        { Add("open"); return ValueTask.FromResult(r); }
        public Task ConnectionFailedAsync(DbConnection c, ConnectionErrorEventData e, CancellationToken ct = default)
        { Add("open failed " + e.Exception.GetType().Name); return Task.CompletedTask; }
    }

    public sealed class PaymentsDb(string cs, AttemptLog? log = null) : DbContext
    {
        public DbSet<PaymentWithDbKey> DbKeyed => Set<PaymentWithDbKey>();
        public DbSet<PaymentWithClientKey> ClientKeyed => Set<PaymentWithClientKey>();
        protected override void OnConfiguring(DbContextOptionsBuilder b) => b.UseNpgsql(cs, o =>
            o.EnableRetryOnFailure(maxRetryCount: 3, maxRetryDelay: TimeSpan.FromSeconds(1), errorCodesToAdd: null))
            .AddInterceptors(log is null ? [] : [log]);
        protected override void OnModelCreating(ModelBuilder m)
        {
            m.Entity<PaymentWithClientKey>().Property(p => p.Id).ValueGeneratedNever();
        }
    }

    public enum Key { DatabaseGenerated, ClientGenerated, ClientGeneratedWithVerifySucceeded }

    [Theory]
    [InlineData(Key.DatabaseGenerated, 12)]   // unfrozen after the first attempt has failed (about 9 s), while EF retries
    [InlineData(Key.ClientGenerated, 12)]
    [InlineData(Key.ClientGeneratedWithVerifySucceeded, 12)]
    [InlineData(Key.DatabaseGenerated, 60)]   // frozen for longer than all attempts together
    public async Task SaveChanges_while_the_database_is_frozen(Key key, int frozenSeconds)
    {
        var reference = $"pay-{Guid.NewGuid():N}";
        var log = new AttemptLog();
        await using var db = new PaymentsDb(Cs, log);
        if (key == Key.DatabaseGenerated) db.DbKeyed.Add(new PaymentWithDbKey { Reference = reference });

        var clientId = Guid.NewGuid();
        if (key != Key.DatabaseGenerated) db.ClientKeyed.Add(new PaymentWithClientKey { Id = clientId, Reference = reference });

        // Warm the pool, so the first attempt uses an open connection, as in a running service.
        await db.Database.OpenConnectionAsync();
        await db.Database.CloseConnectionAsync();

        var clock = Stopwatch.StartNew();
        log.Clock.Start();
        Task unfreeze = Task.CompletedTask;
        async Task Freeze()
        {
            await _postgres.PauseAsync();
            log.Add("frozen");
            unfreeze = Task.Run(async () => { await Task.Delay(TimeSpan.FromSeconds(frozenSeconds)); await _postgres.UnpauseAsync(); });
        }
        // The verifySucceeded variant freezes the server at COMMIT, so the INSERT is done and only the COMMIT outcome is unknown.
        if (key == Key.ClientGeneratedWithVerifySucceeded) log.BeforeFirstCommit = Freeze;
        else await Freeze();

        string outcome;
        try
        {
            if (key == Key.ClientGeneratedWithVerifySucceeded)
            {
                // The documented pattern for an unknown commit outcome: on a retry, first ask the database whether it happened.
                await db.Database.CreateExecutionStrategy().ExecuteInTransactionAsync(
                    ct => db.SaveChangesAsync(acceptAllChangesOnSuccess: false, ct),
                    async ct => { log.Add("verifySucceeded called"); var found = await db.ClientKeyed.AsNoTracking().AnyAsync(p => p.Id == clientId, ct); log.Add($"verifySucceeded returned {found}"); return found; });
                db.ChangeTracker.AcceptAllChanges();
            }
            else
            {
                await db.SaveChangesAsync();
            }
            outcome = "SaveChanges succeeded";
        }
        catch (Exception e)
        {
            var inner = e.InnerException;
            outcome = $"SaveChanges threw {e.GetType().Name}"
                + (inner is null ? "" : $" <- {inner.GetType().Name}{(inner is PostgresException p ? $" {p.SqlState}" : "")}")
                + (inner?.InnerException is { } ii ? $" <- {ii.GetType().Name}" : "");
        }
        var seconds = clock.Elapsed.TotalSeconds;
        await unfreeze;

        long rows = -1;
        for (var i = 0; i < 40 && rows < 0; i++)
        {
            try
            {
                await using var conn = new NpgsqlConnection(_postgres.GetConnectionString() + ";Pooling=false");
                await conn.OpenAsync();
                var table = key == Key.DatabaseGenerated ? "\"DbKeyed\"" : "\"ClientKeyed\"";
                await using var cmd = new NpgsqlCommand($"SELECT count(*) FROM {table} WHERE \"Reference\" = @r", conn);
                cmd.Parameters.AddWithValue("r", reference);
                rows = (long)(await cmd.ExecuteScalarAsync())!;
            }
            catch { await Task.Delay(500); }
        }
        output.WriteLine($"{key} key, frozen {frozenSeconds} s: {outcome} after {seconds:0.0} s; rows with this payment's reference: {rows}");
        output.WriteLine($"  attempts: {string.Join("; ", log.Lines)}");
        Assert.True(rows >= 1);
        switch (key, frozenSeconds)
        {
            // On a loaded CI runner the unfreeze can come after the retries have run out: then the caller gets
            // RetryLimitExceededException and the row is saved once (seen on GitHub Actions on 17 Dec 2026).
            case (Key.DatabaseGenerated, 12) when outcome.Contains("RetryLimitExceededException"): Assert.Equal(1, rows); break;
            case (Key.DatabaseGenerated, 12): Assert.Equal(2, rows); Assert.StartsWith("SaveChanges succeeded", outcome); break;   // a silent duplicate
            case (Key.ClientGenerated, 12) when outcome.Contains("RetryLimitExceededException"): Assert.Equal(1, rows); break;
            case (Key.ClientGenerated, 12): Assert.Equal(1, rows); Assert.Contains("23505", outcome); break;                     // saved, but the caller sees an error
            case (Key.ClientGeneratedWithVerifySucceeded, 12): Assert.Equal(1, rows); Assert.StartsWith("SaveChanges succeeded", outcome); break; // the retry saw the row and stopped
            case (Key.DatabaseGenerated, 60): Assert.Equal(1, rows); Assert.Contains("RetryLimitExceededException", outcome); break; // saved, but the caller sees an error
        }
    }
}
