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
/// Slow handlers: while all slots are busy the partitions are paused, but this thread keeps polling. So it notices a
/// rebalance or a lost partition at once, and a handler may take longer than max.poll.interval.ms. The other side of that: a
/// handler that hangs forever keeps its partition. Give handlers a timeout, and alert on consumer lag.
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
        var paused = false;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (_failure is { } failure) throw new InvalidOperationException("A handler failed; stopped without committing past it", failure);

                // Backpressure: at most maxInFlight messages are being handled. If no slot comes free quickly, pause the
                // partitions and call Consume anyway: only there can this thread hear that they were revoked or lost.
                // (Not at once: a pause drops the messages the client has already fetched.)
                if (!_slots.Wait(TimeSpan.FromMilliseconds(100), ct))
                {
                    consumer.Pause(consumer.Assignment); // each time, because a rebalance may have added a partition
                    paused = true;
                    if (consumer.Consume(TimeSpan.Zero) is { IsPartitionEOF: false } early) // from a partition added in this very call
                    {
                        _slots.Wait(ct);
                        Dispatch(early, ct);
                    }
                    StoreIfDue(consumer, ref lastStore);
                    continue;
                }
                if (paused)
                {
                    consumer.Resume(consumer.Assignment);
                    paused = false;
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
            _failure ??= ex; // a fatal Kafka error, for example: start nothing more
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
