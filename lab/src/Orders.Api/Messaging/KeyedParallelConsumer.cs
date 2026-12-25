using System.Diagnostics;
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
/// Shutdown: the consumer keeps polling, with its partitions paused, until the running handlers are done (up to drainTimeout).
/// So when another instance joins in that time, as in a rolling deploy, the finished offsets are committed before the
/// partitions move. Without the polling, Close leaves the group first and the broker refuses that commit.
///
/// Slow handlers: when all slots have been busy for about 5 seconds (pauseAfter), the partitions are paused and this thread
/// polls again. So it notices a rebalance or a lost partition within about 5 seconds, and a handler may take longer than
/// max.poll.interval.ms. The other side of that: a handler that hangs forever keeps its partition. Give handlers a timeout, and
/// alert on consumer lag.
/// A pause drops the messages that the client has fetched ahead (up to 64 MB), and they are fetched again after it. With a
/// backlog and handlers that often take longer than pauseAfter, set QueuedMaxMessagesKbytes in the config to a few MB or less.
///
/// Failures: the handler owns retries and dead-lettering. An exception that escapes it stops the consumer; the failed
/// message stays uncommitted and no later message of that key runs. To start again, create a new KeyedParallelConsumer: this one
/// remembers the failure, and RunAsync would throw it again at once.
/// A topic that does not exist yet, a missing right and an exceeded max.poll.interval.ms are logged, and the consumer goes on: the
/// client recovers from them. Any other error from Consume stops it too, because going on could skip a message.
/// </summary>
public sealed class KeyedParallelConsumer(
    ConsumerConfig config,
    string topic,
    Func<ConsumeResult<string, string>, CancellationToken, Task> handle,
    int maxInFlight = 64,
    TimeSpan? drainTimeout = null,
    TimeSpan? commitInterval = null,
    TimeSpan? pauseAfter = null,
    Action<IReadOnlyList<TopicPartition>>? onAssigned = null,
    ILogger<KeyedParallelConsumer>? log = null)
{
    private readonly object _gate = new();
    private readonly Dictionary<TopicPartition, PartitionState> _partitions = [];
    private readonly Dictionary<string, Task> _tails = [];   // last scheduled task per key
    private readonly SemaphoreSlim _slots = new(maxInFlight, maxInFlight);
    private readonly TimeSpan _drainTimeout = drainTimeout ?? TimeSpan.FromSeconds(30);
    private readonly TimeSpan _commitInterval = commitInterval ?? TimeSpan.FromSeconds(1);
    // Must stay well below max.poll.interval.ms: until the pause, this thread does not poll.
    private readonly TimeSpan _pauseAfter = pauseAfter ?? TimeSpan.FromMilliseconds(Math.Min(5_000, (config.MaxPollIntervalMs ?? 300_000) / 2));
    private volatile Exception? _failure;
    private readonly Stopwatch _stopping = new();            // runs from the start of the shutdown; only the consumer thread uses it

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
        var slotsFull = new Stopwatch(); // runs while no slot is free
        var paused = false;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (_failure is { } failure) throw new InvalidOperationException("A handler failed; stopped without committing past it", failure);

                // Backpressure: at most maxInFlight messages are being handled. If no slot comes free for a while, pause the
                // partitions and call Consume anyway: only there can this thread hear that they were revoked or lost.
                // Not sooner: a pause drops the messages the client has already fetched. Pausing after 100 ms made a consumer
                // with a backlog and a 200 ms handler five times slower.
                if (!_slots.Wait(TimeSpan.FromMilliseconds(100), ct))
                {
                    slotsFull.Start();
                    if (slotsFull.Elapsed < _pauseAfter)
                    {
                        StoreIfDue(consumer, ref lastStore);
                        continue;
                    }
                    consumer.Pause(consumer.Assignment); // each time, because a rebalance may have added a partition
                    paused = true;
                    if (Poll(consumer, TimeSpan.Zero) is { IsPartitionEOF: false } early) // from a partition added in this very call
                    {
                        _slots.Wait(ct); // very rare. Until a slot comes free this thread does not poll, whatever pauseAfter is
                        Dispatch(early, ct);
                    }
                    StoreIfDue(consumer, ref lastStore);
                    continue;
                }
                slotsFull.Reset();
                if (paused)
                {
                    consumer.Resume(consumer.Assignment);
                    paused = false;
                }

                var result = Poll(consumer, TimeSpan.FromMilliseconds(100));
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
            // Keep polling while the last handlers run, so that a rebalance that starts now is answered before Close.
            _stopping.Start();
            while (_stopping.Elapsed < _drainTimeout && pending.Any(t => !t.IsCompleted))
            {
                try
                {
                    consumer.Pause(consumer.Assignment);
                    consumer.Consume(TimeSpan.FromMilliseconds(100)); // a message returned here is not started and not stored: the next owner gets it
                    StoreIfDue(consumer, ref lastStore); // so that a hard kill during the wait repeats less
                }
                catch (Exception) { WaitQuietly(pending, TimeSpan.FromMilliseconds(100)); } // also from onAssigned: Close must still run
            }
            // Close has no time limit. If the broker does not answer, it can take minutes; the host's shutdown timeout must end the process.
            consumer.Close(); // the revoke handler runs, but the time to wait is used up or nothing is running; then the client commits and leaves the group
        }
    }

    private ConsumeResult<string, string>? Poll(IConsumer<string, string> consumer, TimeSpan timeout)
    {
        try
        {
            return consumer.Consume(timeout);
        }
        catch (ConsumeException ex) when (ex.Error.Code is ErrorCode.UnknownTopicOrPart or ErrorCode.TopicAuthorizationFailed
            or ErrorCode.GroupAuthorizationFailed or ErrorCode.Local_MaxPollExceeded)
        {
            log?.LogError(ex, "Kafka refused to deliver messages; trying again");
            return null;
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
            var left = _drainTimeout - _stopping.Elapsed; // one drainTimeout for the whole shutdown, also when a rebalance starts in it
            WaitQuietly(tasks, left > TimeSpan.Zero ? left : TimeSpan.Zero);
            Store(consumer, parts); // the client commits these when this handler returns, before the partitions move
        }
        lock (_gate) foreach (var p in parts) if (_partitions.Remove(p, out var s)) s.Released = true;
        // The client remembers a pause even after the partition is gone. If the partition came back later, nobody would resume it.
        // Not in the assigned handler: Resume throws there for a partition that this client has never had.
        consumer.Resume(parts);
    }

    private static void WaitQuietly(Task[] tasks, TimeSpan timeout)
    {
        try { Task.WaitAll(tasks, timeout); } catch (AggregateException) { }
    }
}
