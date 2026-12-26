using System.Collections.Concurrent;

namespace PulseSharp.Tests;

internal sealed class TestUiThread : SynchronizationContext, IDisposable
{
    private readonly BlockingCollection<(SendOrPostCallback Callback, object? State)> _work = [];

    public TestUiThread()
    {
        var thread = new Thread(Work) { IsBackground = true };
        thread.Start();
    }

    public static bool IsCurrent => Current is TestUiThread;

    public override void Post(SendOrPostCallback d, object? state)
    {
        _work.Add((d, state));
    }

    public Task<bool> FinishesWhenBlockedOn(Func<Task> action)
    {
        var finished = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        Post(_ =>
        {
            try
            {
                finished.SetResult(action().Wait(TimeSpan.FromSeconds(5)));
            }
            catch (Exception exception)
            {
                finished.SetException(exception);
            }
        }, null);

        return finished.Task;
    }

    public void Dispose()
    {
        _work.CompleteAdding();
    }

    private void Work()
    {
        SetSynchronizationContext(this);

        foreach (var (callback, state) in _work.GetConsumingEnumerable())
        {
            callback(state);
        }
    }
}
