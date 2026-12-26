using System.Diagnostics;

namespace PulseSharp.PostgreSql;

internal sealed class IncomingEventsMover(Func<CancellationToken, Task> move) : IAsyncDisposable
{
    private static readonly TimeSpan CheckEvery = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan FirstWaitForCommit = TimeSpan.FromMilliseconds(10);

    private readonly Lock _startLock = new();
    private readonly SemaphoreSlim _moveLock = new(1, 1);
    private readonly SemaphoreSlim _wake = new(0);
    private readonly CancellationTokenSource _stop = new();
    private Task? _backgroundTask;
    private long _saveCount;
    private long _movedSaveCount;
    private long _lastMovedAt;
    private long _transactionMayBeOpenUntil;

    private bool TransactionMayBeOpen => Stopwatch.GetTimestamp() < Volatile.Read(ref _transactionMayBeOpenUntil);

    public void EventsSaved(bool inOpenTransaction)
    {
        if (inOpenTransaction)
        {
            Volatile.Write(ref _transactionMayBeOpenUntil, Stopwatch.GetTimestamp() + (long)(CheckEvery.TotalSeconds * Stopwatch.Frequency));
        }

        Interlocked.Increment(ref _saveCount);

        lock (_startLock)
        {
            _backgroundTask ??= Task.Run(MoveInBackground);
        }

        if (_wake.CurrentCount == 0)
        {
            _wake.Release();
        }
    }

    public async Task WaitUntilMoved(CancellationToken cancellationToken)
    {
        if (TransactionMayBeOpen || Stopwatch.GetElapsedTime(Volatile.Read(ref _lastMovedAt)) >= CheckEvery)
        {
            Interlocked.Increment(ref _saveCount);
        }

        var savesToWaitFor = Interlocked.Read(ref _saveCount);

        if (Interlocked.Read(ref _movedSaveCount) >= savesToWaitFor)
        {
            return;
        }

        await _moveLock.WaitAsync(cancellationToken);

        try
        {
            if (_movedSaveCount < savesToWaitFor)
            {
                var savesBeforeMove = Interlocked.Read(ref _saveCount);

                await move(cancellationToken);

                Interlocked.Exchange(ref _movedSaveCount, savesBeforeMove);
                Volatile.Write(ref _lastMovedAt, Stopwatch.GetTimestamp());
            }
        }
        finally
        {
            _moveLock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();

        if (_backgroundTask is { } backgroundTask)
        {
            await backgroundTask.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        _stop.Dispose();
        _wake.Dispose();
        _moveLock.Dispose();
    }

    private async Task MoveInBackground()
    {
        var wait = Timeout.InfiniteTimeSpan;

        while (true)
        {
            var wasWoken = await _wake.WaitAsync(wait, _stop.Token);

            if (!wasWoken)
            {
                Interlocked.Increment(ref _saveCount);
            }

            try
            {
                await WaitUntilMoved(_stop.Token);

                wait = NextWait(wait, wasWoken);
            }
            catch (Exception) when (!_stop.IsCancellationRequested)
            {
                wait = CheckEvery;
            }
        }
    }

    private TimeSpan NextWait(TimeSpan lastWait, bool wasWoken)
    {
        if (!TransactionMayBeOpen)
        {
            return Timeout.InfiniteTimeSpan;
        }

        return wasWoken ? FirstWaitForCommit : lastWait * 2;
    }
}
