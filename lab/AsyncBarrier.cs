namespace EfConcurrency.Tests;

/// <summary>
/// Lets every participant wait until all have arrived, without holding a thread. A System.Threading.Barrier blocks one pool
/// thread per participant: with 20 handlers the pool runs out, the last handlers cannot finish opening their connection, and
/// when one of them fails with a timeout the others wait forever.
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
