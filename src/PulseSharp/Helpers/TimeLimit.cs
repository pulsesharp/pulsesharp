namespace PulseSharp.Helpers;

internal static class TimeLimit
{
    public static async Task Run(
        Func<CancellationToken, Task> work,
        TimeSpan? limit,
        TimeSpan grace,
        string what,
        string setting,
        TimeProvider time,
        CancellationToken cancellationToken
    )
    {
        if (limit is not { } allowed)
        {
            await work(cancellationToken);

            return;
        }

        using var stopWork = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var timer = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var stop = stopWork.Token;
        var task = Task.Run(() => work(stop), CancellationToken.None);
        var timeUp = Task.Delay(allowed, time, timer.Token);

        if (await Task.WhenAny(task, timeUp) == task)
        {
            await timer.CancelAsync();
            await task;

            return;
        }

        await stopWork.CancelAsync();

        var graceOver = Task.Delay(grace, time, CancellationToken.None);

        if (await Task.WhenAny(task, graceOver) != task)
        {
            _ = task.ContinueWith(static finished => finished.Exception, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously);
            ThrowStopped(what, setting, allowed, cancellationToken);
        }

        try
        {
            await task;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            ThrowStopped(what, setting, allowed, cancellationToken);
        }
    }

    private static void ThrowStopped(string what, string setting, TimeSpan allowed, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        throw new TimeoutException($"{what} took longer than {allowed.TotalSeconds:0.##} seconds and was stopped. If it needs more time, raise {setting}.");
    }
}
