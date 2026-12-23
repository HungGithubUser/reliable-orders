using Confluent.Kafka;

namespace Orders.Api.Messaging;

/// <summary>
/// A Kafka consumer that handles messages of DIFFERENT keys concurrently and messages of the SAME key strictly one after
/// another, in partition order. A plain consumer handles one message per partition at a time, so a 5 ms handler caps a
/// partition at ~200 messages a second however many keys it carries.
///
/// Offsets: a partition's offset is committed only up to the lowest offset still in flight. If message 10 is slow and
/// 11..99 are done, the committed position stays at 10; after a crash, 10..99 are delivered again. Nothing is lost,
/// and the duplicates are why handlers must be idempotent (see OrderSummaryProjector).
///
/// The offsets are only stored here; the client commits them in the background. A synchronous Commit blocks this thread for
/// as long as the broker does not answer, and only this thread can notice that the partitions are lost.
///
/// Rebalance: when partitions are revoked, the consumer waits for their in-flight messages (up to drainTimeout),
/// stores what finished, and only then lets the group move them, so the next owner does not run a key's message
/// while this instance is still running the previous one. Lost partitions (session timeout) are dropped uncommitted.
/// Messages still queued after that, or at shutdown, are not started. A handler that is still running can overlap with
/// the next owner.
///
/// Failures: the handler owns retries and dead-lettering. An exception that escapes it stops the consumer; the failed
/// message stays uncommitted and no later message of that key runs.
/// </summary>
public sealed class KeyedParallelConsumer(
    ConsumerConfig config,
    string topic,
    Func<ConsumeResult<string, string>, CancellationToken, Task> handle,
    int maxInFlight = 64,
    TimeSpan? drainTimeout = null,
    TimeSpan? commitInterval = null,
    Action<IReadOnlyList<TopicPartition>>? onAssigned = null,
    ILogger<KeyedParallelConsumer>? log = null)
{
    private readonly object _gate = new();
    private readonly Dictionary<TopicPartition, PartitionState> _partitions = [];
    private readonly Dictionary<string, Task> _tails = [];   // last scheduled task per key
    private readonly SemaphoreSlim _slots = new(maxInFlight, maxInFlight);
    private readonly TimeSpan _drainTimeout = drainTimeout ?? TimeSpan.FromSeconds(30);
    private readonly TimeSpan _commitInterval = commitInterval ?? TimeSpan.FromSeconds(1);
    private volatile Exception? _failure;
    private bool _drained;                                   // shutdown has waited already; only the consumer thread uses it

    private sealed class PartitionState
    {
        public readonly SortedSet<long> InFlight = [];
        public long Next = -1;          // highest dispatched offset + 1; -1 = nothing dispatched yet
        public long Stored = -1;        // handed to the client, which commits it
        public volatile bool Released;  // revoked or lost: start nothing more
        public readonly List<Task> Tasks = [];
    }

    public Task RunAsync(CancellationToken ct) =>
        Task.Factory.StartNew(() => Run(ct), ct, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Run(CancellationToken ct)
    {
        config.EnableAutoCommit = true;         // the client commits stored offsets: every interval, on revoke and on Close
        config.AutoCommitIntervalMs = Math.Max(1, (int)_commitInterval.TotalMilliseconds);
        config.EnableAutoOffsetStore = false;   // and only contiguous completed offsets are stored, by us
        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetPartitionsAssignedHandler((_, parts) =>
            {
                lock (_gate) foreach (var p in parts) _partitions[p] = new PartitionState();
                onAssigned?.Invoke(parts); // for logging and metrics (and tests)
            })
            .SetPartitionsRevokedHandler((c, parts) => DrainAndRelease(c, parts.Select(p => p.TopicPartition).ToList(), store: true))
            .SetPartitionsLostHandler((c, parts) => DrainAndRelease(c, parts.Select(p => p.TopicPartition).ToList(), store: false))
            .SetOffsetsCommittedHandler((_, result) =>
            {
                // Coordinator unavailable, a rebalance, evicted: the offsets stay stored, so the next interval tries again.
                var error = result.Offsets.Select(o => o.Error).Prepend(result.Error).FirstOrDefault(e => e.IsError && e.Code != ErrorCode.Local_NoOffset);
                if (error is not null) log?.LogWarning("Offset commit failed: {Reason}; retrying in {Interval}", error.Reason, _commitInterval);
            })
            .Build();
        consumer.Subscribe(topic);
        var lastStore = DateTime.UtcNow;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (_failure is { } failure) throw new InvalidOperationException("A handler failed; stopped without committing past it", failure);

                // Backpressure: at most maxInFlight messages are being handled. While all slots are busy we stop
                // fetching (rebalance callbacks then wait too, which is fine for short stalls; max.poll.interval.ms
                // is the hard limit).
                if (!_slots.Wait(TimeSpan.FromMilliseconds(100), ct))
                {
                    StoreIfDue(consumer, ref lastStore);
                    continue;
                }

                var result = consumer.Consume(TimeSpan.FromMilliseconds(100));
                if (result is null || result.IsPartitionEOF) _slots.Release();
                else Dispatch(result, ct);

                StoreIfDue(consumer, ref lastStore);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            _failure ??= ex; // Consume throws when max.poll.interval.ms is exceeded: the partitions are gone, start nothing more
            throw;
        }
        finally
        {
            Task[] pending;
            lock (_gate) pending = _partitions.Values.SelectMany(p => p.Tasks).ToArray();
            WaitQuietly(pending, _drainTimeout);
            _drained = true;
            consumer.Close(); // the revoke handler runs, but does not wait a second time; then the client commits and leaves the group
        }
    }

    private void Dispatch(ConsumeResult<string, string> result, CancellationToken ct)
    {
        var key = result.Message.Key ?? "";
        var offset = result.Offset.Value;
        lock (_gate)
        {
            if (!_partitions.TryGetValue(result.TopicPartition, out var state))
            {
                _slots.Release(); // partition was revoked between fetch and dispatch: the next owner gets it
                return;
            }
            state.InFlight.Add(offset);
            state.Next = Math.Max(state.Next, offset + 1);

            var previous = _tails.GetValueOrDefault(key, Task.CompletedTask);
            var task = Task.Run(() => RunAfterAsync(previous, result, state, offset, ct)); // never runs the handler under the lock
            _tails[key] = task;
            state.Tasks.Add(task);
            _ = task.ContinueWith(t => { lock (_gate) if (_tails.GetValueOrDefault(key) == t) _tails.Remove(key); }, TaskScheduler.Default);
        }
    }

    private async Task RunAfterAsync(Task previous, ConsumeResult<string, string> result, PartitionState state, long offset, CancellationToken ct)
    {
        try
        {
            await previous.ConfigureAwait(false); // the same key's earlier message must finish first
            // Something failed, the partition is no longer ours, or we are stopping: run nothing more, commit nothing past it.
            if (_failure is not null || state.Released || ct.IsCancellationRequested) return;
            await handle(result, ct).ConfigureAwait(false);
            lock (_gate) state.InFlight.Remove(offset);
        }
        catch (Exception ex)
        {
            if (!ct.IsCancellationRequested) _failure ??= ex;
        }
        finally
        {
            _slots.Release();
        }
    }

    private void StoreIfDue(IConsumer<string, string> consumer, ref DateTime lastStore)
    {
        if (DateTime.UtcNow - lastStore < _commitInterval) return;
        Store(consumer, null);
        lastStore = DateTime.UtcNow;
    }

    /// <summary>Stores, per partition, the lowest offset still in flight (or the next offset if none is). Does not wait for the broker.</summary>
    private void Store(IConsumer<string, string> consumer, ICollection<TopicPartition>? only)
    {
        lock (_gate)
        {
            foreach (var (tp, s) in _partitions)
            {
                if (only is not null && !only.Contains(tp)) continue;
                s.Tasks.RemoveAll(t => t.IsCompleted);
                if (s.Next < 0) continue;
                var position = s.InFlight.Count > 0 ? s.InFlight.Min : s.Next;
                if (position <= s.Stored) continue;
                try
                {
                    consumer.StoreOffset(new TopicPartitionOffset(tp, position));
                    s.Stored = position;
                }
                catch (KafkaException ex) when (!ex.Error.IsFatal) { } // no longer ours; the revoked or lost handler runs in a moment
            }
        }
    }

    private void DrainAndRelease(IConsumer<string, string> consumer, List<TopicPartition> parts, bool store)
    {
        Task[] tasks;
        lock (_gate) tasks = parts.Where(_partitions.ContainsKey).SelectMany(p => _partitions[p].Tasks).ToArray();
        if (store)
        {
            if (!_drained) WaitQuietly(tasks, _drainTimeout);
            Store(consumer, parts); // the client commits these when this handler returns, before the partitions move
        }
        lock (_gate) foreach (var p in parts) if (_partitions.Remove(p, out var s)) s.Released = true;
    }

    private static void WaitQuietly(Task[] tasks, TimeSpan timeout)
    {
        try { Task.WaitAll(tasks, timeout); } catch (AggregateException) { }
    }
}
