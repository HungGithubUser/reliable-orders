using System.Collections.Concurrent;
using MassTransit;
using MassTransit.EntityFrameworkCoreIntegration;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace MassTransitOutbox.Tests.SkippedOutbox;

// A check for your own tests: did one transaction try to save both the entity and the outbox message?
// It records before the save, so it cannot see a rollback. OutboxRecorderTests shows where it is wrong.
public sealed class OutboxRecorder : SaveChangesInterceptor
{
    readonly ConcurrentDictionary<object, ConcurrentQueue<object>> _saves = new();

    public bool SavedTogether<TEntity, TMessage>() where TMessage : class => _saves.Values.Any(s =>
        s.OfType<TEntity>().Any() &&
        s.OfType<OutboxMessage>().Any(m => m.MessageType.Split(';').Contains(MessageUrn.ForTypeString<TMessage>())));

    public override InterceptionResult<int> SavingChanges(DbContextEventData e, InterceptionResult<int> result)
    {
        Record(e.Context!);
        return result;
    }

    public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData e, InterceptionResult<int> result, CancellationToken ct = default)
    {
        Record(e.Context!);
        return new(result);
    }

    void Record(DbContext db)
    {
        // No open transaction: this save is its own transaction.
        object transaction = db.Database.CurrentTransaction?.TransactionId ?? new object();
        foreach (var entry in db.ChangeTracker.Entries().Where(x => x.State != EntityState.Unchanged))
            _saves.GetOrAdd(transaction, _ => new()).Enqueue(entry.Entity);
    }
}
