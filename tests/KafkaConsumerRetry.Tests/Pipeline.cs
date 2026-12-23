using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace KafkaConsumerRetry.Tests;

/// <summary>What a consumer does with a message its handler rejected.</summary>
public enum Strategy
{
    /// <summary>Sleep in the poll loop and call the handler again.</summary>
    BlockInPlace,
    /// <summary>Pause the message's partition, keep polling the others, call the handler again when the delay is over.</summary>
    PauseThePartition,
    /// <summary>Publish the message to a retry topic and move on. A second consumer handles the retry topic after a delay.</summary>
    RetryTopic,
    /// <summary>As RetryTopic, and while a key has a message in the retry topic, later messages for that key follow it there.</summary>
    RetryTopicParkingTheKey,
}

/// <summary>One successful call of the handler.</summary>
public sealed record Handled(string Key, int Version, int Partition, double ProducedMs, double HandledMs, string Consumer, string Via);

/// <summary>One call of the handler, successful or not.</summary>
public sealed record Attempt(string Key, int Version, string Consumer, double AtMs, bool Ok);

/// <summary>
/// A topic with three partitions, a producer that writes versioned events for thirty keys, and one or two consumers
/// that handle them with the given retry strategy. Everything the handler is asked to do is recorded with its time.
/// </summary>
public sealed class Pipeline : IAsyncDisposable
{
    public const int Partitions = 3;
    public const int Keys = 30;
    public static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(2);

    readonly string _bootstrap;
    readonly Strategy _strategy;
    readonly Func<string, int, bool> _fails;
    readonly IProducer<string, string> _producer;
    readonly List<Worker> _workers = [];
    readonly ConcurrentDictionary<string, int> _parked = new();

    public string Topic { get; } = $"orders-{Guid.NewGuid():N}";
    public string RetryTopic => Topic + ".retry";
    public Stopwatch Clock { get; } = Stopwatch.StartNew();
    public ConcurrentQueue<Handled> Handled { get; } = new();
    public ConcurrentQueue<Attempt> Attempts { get; } = new();
    public ConcurrentQueue<string> Errors { get; } = new();
    public int Produced { get; private set; }

    Pipeline(string bootstrap, Strategy strategy, Func<string, int, bool> fails)
    {
        _bootstrap = bootstrap;
        _strategy = strategy;
        _fails = fails;
        _producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = bootstrap, EnableIdempotence = true }).Build();
    }

    /// <param name="fails">Called with key and version on every attempt; true makes the handler reject the message.</param>
    public static async Task<Pipeline> StartAsync(string bootstrap, Strategy strategy, int consumers, Func<string, int, bool> fails,
        Action<ConsumerConfig>? configure = null)
    {
        var p = new Pipeline(bootstrap, strategy, fails);
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build())
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = p.Topic, NumPartitions = Partitions, ReplicationFactor = 1 },
                new TopicSpecification { Name = p.RetryTopic, NumPartitions = Partitions, ReplicationFactor = 1 },
            ]);

        for (var i = 0; i < consumers; i++)
            p._workers.Add(new Worker(p, $"consumer-{i}", p.Topic, "orders", retryTopic: false, configure));
        if (strategy is Strategy.RetryTopic or Strategy.RetryTopicParkingTheKey)
            p._workers.Add(new Worker(p, "retry-consumer", p.RetryTopic, "orders.retry", retryTopic: true, configure));

        var deadline = p.Clock.Elapsed + TimeSpan.FromSeconds(30);
        while (p._workers.Any(w => w.AssignedCount == 0) || p.MainAssigned() != Partitions)
        {
            if (p.Clock.Elapsed > deadline) throw new TimeoutException("the consumers were not assigned their partitions within 30 s");
            await Task.Delay(100);
        }
        await Task.Delay(1000);   // let the first fetches go out before the stream starts
        return p;
    }

    /// <summary>One more consumer joins the group and leaves again. Both rebalances revoke every partition of the consumers
    /// that were there (the default assignor is not cooperative), and afterwards those consumers own all partitions again.</summary>
    public async Task JoinAndLeaveAsync()
    {
        var guest = new Worker(this, "guest", Topic, "orders", retryTopic: false, configure: null);
        try
        {
            await WaitUntilAsync(() => guest.AssignedCount > 0 && guest.AssignedCount + MainAssigned() == Partitions,
                TimeSpan.FromSeconds(30), "sharing the partitions with the guest");
        }
        finally { await guest.StopAsync(); }
        await WaitUntilAsync(() => MainAssigned() == Partitions, TimeSpan.FromSeconds(30), "getting the guest's partitions back");
    }

    int MainAssigned() => _workers.Where(w => !w.IsRetry).Sum(w => w.AssignedCount);

    /// <summary>Writes <paramref name="count"/> events, one every <paramref name="everyMs"/> ms: key order-0 … order-29 in turn,
    /// each key always on the same partition, each event with the next version number for its key and the time it was sent.</summary>
    public Task ProduceStreamAsync(int count, int everyMs) => Task.Factory.StartNew(() =>
    {
        for (var i = 0; i < count; i++)
        {
            var key = i % Keys;
            var message = new Message<string, string> { Key = $"order-{key}", Value = $"{i / Keys + 1}|{Clock.Elapsed.TotalMilliseconds:F1}" };
            _producer.Produce(new TopicPartition(Topic, key % Partitions), message, report =>
            {
                if (report.Error.IsError) Errors.Enqueue($"produce: {report.Error.Code}");
            });
            Produced = i + 1;
            Thread.Sleep(everyMs);
        }
        _producer.Flush(TimeSpan.FromSeconds(10));
    }, TaskCreationOptions.LongRunning);

    public async Task WaitUntilAsync(Func<bool> done, TimeSpan timeout, string what)
    {
        var deadline = Clock.Elapsed + timeout;
        while (!done())
        {
            if (Clock.Elapsed > deadline) throw new TimeoutException($"{what} did not happen within {timeout.TotalSeconds:F0} s");
            await Task.Delay(50);
        }
    }

    bool TryHandle(ConsumeResult<string, string> r, string consumer, string via)
    {
        var parts = r.Message.Value.Split('|');
        var version = int.Parse(parts[0]);
        var ok = !_fails(r.Message.Key, version);
        var now = Clock.Elapsed.TotalMilliseconds;
        Attempts.Enqueue(new Attempt(r.Message.Key, version, consumer, now, ok));
        if (ok)
            Handled.Enqueue(new Handled(r.Message.Key, version, r.Partition.Value, double.Parse(parts[1]), now, consumer, via));
        return ok;
    }

    void PublishToRetry(ConsumeResult<string, string> r, int failedAttempts)
    {
        var message = new Message<string, string>
        {
            Key = r.Message.Key,
            Value = r.Message.Value,
            Headers = new Headers { { "failed-attempts", Encoding.UTF8.GetBytes(failedAttempts.ToString()) } },
        };
        // Same partition number as the source, and wait for the broker's answer before the source offset is stored.
        _producer.ProduceAsync(new TopicPartition(RetryTopic, r.Partition), message).GetAwaiter().GetResult();
    }

    public async ValueTask DisposeAsync()
    {
        await Task.WhenAll(_workers.Select(w => w.StopAsync()));
        _producer.Dispose();
    }

    /// <summary>One consumer with its own poll loop.</summary>
    sealed class Worker
    {
        readonly Pipeline _p;
        readonly string _name;
        readonly IConsumer<string, string> _consumer;
        readonly CancellationTokenSource _stop = new();
        readonly Task _loop;
        readonly Dictionary<TopicPartition, Held> _held = [];
        int _assigned;

        sealed class Held(ConsumeResult<string, string> message, TimeSpan due)
        {
            public ConsumeResult<string, string> Message { get; } = message;
            public TimeSpan Due { get; set; } = due;
        }

        public bool IsRetry { get; }
        public int AssignedCount => Volatile.Read(ref _assigned);

        public Worker(Pipeline p, string name, string topic, string group, bool retryTopic, Action<ConsumerConfig>? configure)
        {
            _p = p;
            _name = name;
            IsRetry = retryTopic;
            var config = new ConsumerConfig
            {
                BootstrapServers = p._bootstrap,
                GroupId = group,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoOffsetStore = false,   // the loop stores an offset when it is done with the message; auto-commit sends it
            };
            configure?.Invoke(config);
            _consumer = new ConsumerBuilder<string, string>(config)
                .SetPartitionsAssignedHandler((_, partitions) => Interlocked.Add(ref _assigned, partitions.Count))
                .SetPartitionsRevokedHandler((consumer, partitions) =>
                {
                    Interlocked.Add(ref _assigned, -partitions.Count);
                    // Runs on the poll thread, inside Consume. A partition that is revoked while paused would come back paused.
                    foreach (var tpo in partitions)
                        if (_held.Remove(tpo.TopicPartition)) consumer.Resume([tpo.TopicPartition]);
                })
                .SetErrorHandler((_, e) => Error($"error handler: {e.Code}"))
                .Build();
            _consumer.Subscribe(topic);
            _loop = Task.Factory.StartNew(Poll, TaskCreationOptions.LongRunning);
        }

        void Error(string text)
        {
            if (_p.Errors.Count < 50) _p.Errors.Enqueue($"{_name} at {_p.Clock.Elapsed.TotalSeconds:F1} s: {text}");
        }

        void Poll()
        {
            while (!_stop.IsCancellationRequested)
            {
                RetryHeldMessagesThatAreDue();
                ConsumeResult<string, string>? r;
                try { r = _consumer.Consume(TimeSpan.FromMilliseconds(50)); }
                catch (ConsumeException e) { Error($"Consume: {e.Error.Code}"); continue; }
                if (r is null) continue;

                if (IsRetry) HandleFromRetryTopic(r);
                else switch (_p._strategy)
                {
                    case Strategy.BlockInPlace:
                        while (!_p.TryHandle(r, _name, "main") && !_stop.IsCancellationRequested)
                            Thread.Sleep(RetryDelay);
                        Store(r);
                        break;

                    case Strategy.PauseThePartition:
                        if (_held.ContainsKey(r.TopicPartition))
                            Error($"Consume returned offset {r.Offset.Value} of paused partition {r.Partition.Value}");
                        else if (_p.TryHandle(r, _name, "main"))
                            Store(r);
                        else
                        {
                            _consumer.Pause([r.TopicPartition]);
                            _held[r.TopicPartition] = new Held(r, _p.Clock.Elapsed + RetryDelay);
                        }
                        break;

                    case Strategy.RetryTopic:
                        if (!_p.TryHandle(r, _name, "main"))
                            _p.PublishToRetry(r, failedAttempts: 1);
                        Store(r);
                        break;

                    case Strategy.RetryTopicParkingTheKey:
                        // Only this loop parks keys of this partition, so "not parked" cannot change before the handler runs.
                        if (_p._parked.GetValueOrDefault(r.Message.Key) > 0)
                        {
                            _p._parked.AddOrUpdate(r.Message.Key, 1, (_, n) => n + 1);
                            _p.PublishToRetry(r, failedAttempts: 0);
                        }
                        else if (!_p.TryHandle(r, _name, "main"))
                        {
                            _p._parked.AddOrUpdate(r.Message.Key, 1, (_, n) => n + 1);
                            _p.PublishToRetry(r, failedAttempts: 1);
                        }
                        Store(r);
                        break;
                }
            }
            try { _consumer.Close(); } catch (KafkaException e) { Error($"Close: {e.Error.Code}"); }
            _consumer.Dispose();
        }

        void RetryHeldMessagesThatAreDue()
        {
            foreach (var (partition, held) in _held.ToList())
            {
                if (_p.Clock.Elapsed < held.Due) continue;
                if (_p.TryHandle(held.Message, _name, "main"))
                {
                    Store(held.Message);
                    _held.Remove(partition);
                    _consumer.Resume([partition]);
                }
                else held.Due = _p.Clock.Elapsed + RetryDelay;
            }
        }

        void HandleFromRetryTopic(ConsumeResult<string, string> r)
        {
            var failedAttempts = int.Parse(Encoding.UTF8.GetString(r.Message.Headers.GetLastBytes("failed-attempts")));
            if (failedAttempts > 0)
            {
                // Every failed message waits the same time, so the oldest in the partition is always due first.
                var wait = r.Message.Timestamp.UtcDateTime + RetryDelay - DateTime.UtcNow;
                if (wait > TimeSpan.Zero) Thread.Sleep(wait);
            }

            if (_p._strategy == Strategy.RetryTopic)
            {
                if (!_p.TryHandle(r, _name, "retry"))
                    _p.PublishToRetry(r, failedAttempts + 1);       // to the back of the retry topic
            }
            else
            {
                // Parked keys must leave the retry topic in the order they entered it, so a failure here waits in place.
                while (!_p.TryHandle(r, _name, "retry") && !_stop.IsCancellationRequested)
                    Thread.Sleep(RetryDelay);
                _p._parked.AddOrUpdate(r.Message.Key, 0, (_, n) => n - 1);
            }
            Store(r);
        }

        void Store(ConsumeResult<string, string> r)
        {
            try { _consumer.StoreOffset(r); }
            catch (KafkaException e) { Error($"StoreOffset partition {r.Partition.Value}: {e.Error.Code}"); }
        }

        public Task StopAsync()
        {
            _stop.Cancel();
            return _loop;
        }
    }
}
