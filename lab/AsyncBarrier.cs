namespace EfConcurrency.Tests;

/// <summary>
/// Lets every participant wait until all have arrived, without holding a thread. A System.Threading.Barrier blocks one pool
/// thread per participant. With 20 handlers on a few cores the pool then has to grow before the last ones can finish opening
/// their connection, and if one of them fails with a timeout, the others wait forever.
/// </summary>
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
