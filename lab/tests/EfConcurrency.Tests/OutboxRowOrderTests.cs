using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using Xunit.Abstractions;

namespace EfConcurrency.Tests;

// An outbox relay that publishes in the order of an identity column (seq) relies on the rows being inserted in the order
// the events happened. EF Core sorts the inserts of one SaveChanges by primary key, not by the order of the Add calls.
// With the message id as the key, seq follows the ids, and version 7 UUIDs made in the same millisecond are in random order.
public sealed class OutboxRowOrderTests(ITestOutputHelper output) : IAsyncLifetime
{
    const int Saves = 200;
    const int RowsPerSave = 5;
    readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async Task InitializeAsync()
    {
        await _postgres.StartAsync();
        await using var db = new OutboxDb(_postgres.GetConnectionString());
        await db.Database.EnsureCreatedAsync();
    }

    public Task DisposeAsync() => _postgres.DisposeAsync().AsTask();

    [Fact]
    public async Task With_the_message_id_as_the_key_seq_does_not_follow_the_order_of_the_events()
    {
        var outOfOrder = await SavesOutOfOrderAsync(db => db.KeyedById);
        output.WriteLine($"key = id: {outOfOrder} of {Saves} SaveChanges with {RowsPerSave} rows got seq numbers in the wrong order");
        Assert.True(outOfOrder > 0);
    }

    [Fact]
    public async Task With_seq_as_the_key_and_a_unique_message_id_seq_follows_the_order_of_the_events()
    {
        var outOfOrder = await SavesOutOfOrderAsync(db => db.KeyedBySeq);
        output.WriteLine($"key = seq: {outOfOrder} of {Saves} SaveChanges with {RowsPerSave} rows got seq numbers in the wrong order");
        Assert.Equal(0, outOfOrder);
    }

    async Task<int> SavesOutOfOrderAsync<T>(Func<OutboxDb, DbSet<T>> set) where T : class, IOutboxRow, new()
    {
        for (var save = 0; save < Saves; save++)
        {
            await using var db = new OutboxDb(_postgres.GetConnectionString());
            for (var position = 0; position < RowsPerSave; position++)
                set(db).Add(new T { Id = Guid.CreateVersion7(), Save = save, Position = position });
            await db.SaveChangesAsync();
        }

        await using var read = new OutboxDb(_postgres.GetConnectionString());
        var rows = await set(read).AsNoTracking().OrderBy(r => r.Seq).ToListAsync();   // the way a relay reads them
        Assert.Equal(Saves * RowsPerSave, rows.Count);
        return rows.GroupBy(r => r.Save).Count(g => !g.Select(r => r.Position).SequenceEqual(Enumerable.Range(0, RowsPerSave)));
    }
}

public interface IOutboxRow
{
    Guid Id { get; set; }
    long Seq { get; }
    int Save { get; set; }
    int Position { get; set; }
}

public sealed class OutboxRowKeyedById : IOutboxRow
{
    public Guid Id { get; set; }
    public long Seq { get; set; }
    public int Save { get; set; }
    public int Position { get; set; }
}

public sealed class OutboxRowKeyedBySeq : IOutboxRow
{
    public Guid Id { get; set; }
    public long Seq { get; set; }
    public int Save { get; set; }
    public int Position { get; set; }
}

public sealed class OutboxDb(string connectionString) : DbContext
{
    public DbSet<OutboxRowKeyedById> KeyedById => Set<OutboxRowKeyedById>();
    public DbSet<OutboxRowKeyedBySeq> KeyedBySeq => Set<OutboxRowKeyedBySeq>();

    protected override void OnConfiguring(DbContextOptionsBuilder options) => options.UseNpgsql(connectionString);

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<OutboxRowKeyedById>(row =>
        {
            row.HasKey(r => r.Id);                         // wrong: the inserts are sorted by id
            row.Property(r => r.Seq).UseIdentityAlwaysColumn();
        });
        model.Entity<OutboxRowKeyedBySeq>(row =>
        {
            row.HasKey(r => r.Seq);                        // right: the inserts keep the order of the Add calls
            row.Property(r => r.Seq).UseIdentityAlwaysColumn();
            row.HasIndex(r => r.Id).IsUnique();            // still the message id consumers deduplicate on
        });
    }
}
