namespace KafkaConsumerRetry.Tests;

/// <summary>Delay between sending and handling, for one group of messages.</summary>
public sealed record Delay(int Count, double MedianMs, double MaxMs, int LaterThanOneSecond)
{
    public static Delay Of(IEnumerable<Handled> messages)
    {
        var ms = messages.Select(h => h.HandledMs - h.ProducedMs).Order().ToList();
        return ms.Count == 0 ? new Delay(0, 0, 0, 0) : new Delay(ms.Count, ms[ms.Count / 2], ms[^1], ms.Count(d => d > 1000));
    }

    public override string ToString() => Count == 0 ? "no messages" : $"{Count} messages, median {MedianMs:F0} ms, max {MaxMs:F0} ms, {LaterThanOneSecond} later than 1 s";
}

/// <summary>What one run did to the messages around the one that failed.</summary>
public sealed record Measured(
    int AttemptsOnFailingMessage, double FailingMessageDelayMs, Delay Before,
    Delay SameKey, Delay SamePartition, Delay SameConsumer, Delay OtherConsumer,
    int OutOfOrder, int NewerHandledFirst, int NewestHandledFirst, int Missing, int Duplicates)
{
    public static Measured From(Pipeline p, string failingKey, int failingVersion)
    {
        var handled = p.Handled.OrderBy(h => h.HandledMs).ToList();
        var attempts = p.Attempts.Where(a => a.Key == failingKey && a.Version == failingVersion).OrderBy(a => a.AtMs).ToList();
        var failing = handled.First(h => h.Key == failingKey && h.Version == failingVersion);

        // Who read which partition of the main topic.
        var owner = handled.Where(h => h.Via == "main").GroupBy(h => h.Partition).ToDictionary(g => g.Key, g => g.First().Consumer);
        var failingConsumer = attempts[0].Consumer;

        // Messages sent while the failing message was being retried.
        var during = handled.Where(h => h.ProducedMs > failing.ProducedMs && h.ProducedMs < failing.HandledMs).ToList();
        var sameKey = during.Where(h => h.Key == failingKey);
        var samePartition = during.Where(h => h.Key != failingKey && h.Partition == failing.Partition);
        var sameConsumer = during.Where(h => h.Partition != failing.Partition && owner[h.Partition] == failingConsumer);
        var otherConsumer = during.Where(h => owner[h.Partition] != failingConsumer);

        var outOfOrder = 0;
        var newest = new Dictionary<string, int>();
        foreach (var h in handled)
        {
            if (newest.TryGetValue(h.Key, out var seen) && h.Version < seen) outOfOrder++;
            else newest[h.Key] = h.Version;
        }
        var newerFirst = handled.Where(h => h.Key == failingKey && h.Version > failingVersion && h.HandledMs < failing.HandledMs).ToList();
        var distinct = handled.Select(h => (h.Key, h.Version)).Distinct().Count();

        return new Measured(attempts.Count, failing.HandledMs - failing.ProducedMs,
            Delay.Of(handled.Where(h => h.ProducedMs < failing.ProducedMs)),
            Delay.Of(sameKey), Delay.Of(samePartition), Delay.Of(sameConsumer), Delay.Of(otherConsumer),
            outOfOrder, newerFirst.Count, newerFirst.Count == 0 ? 0 : newerFirst.Max(h => h.Version),
            p.Produced - distinct, handled.Count - distinct);
    }

    public IEnumerable<string> Lines()
    {
        yield return $"failing message handled after {AttemptsOnFailingMessage} attempts, {FailingMessageDelayMs / 1000:F1} s after it was sent; before it: {Before}";
        yield return $"sent during the retries, same key: {SameKey}";
        yield return $"sent during the retries, other keys in the same partition: {SamePartition}";
        yield return $"sent during the retries, the same consumer's other partition: {SameConsumer}";
        yield return $"sent during the retries, the other consumer's partition: {OtherConsumer}";
        yield return $"events handled after a newer event for the same key: {OutOfOrder}; newer events for the failing key handled before it: {NewerHandledFirst} (up to version {NewestHandledFirst}); never handled: {Missing}; handled twice: {Duplicates}";
    }
}
