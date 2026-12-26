using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal enum SaveReason
{
    EventsHandled,
    NothingLeftToDo,
    Stopping
}

internal sealed class ProgressSaver(string handlerName, string workerId, HandlerQueue queue, IPulseStore store, TimeProvider time)
{
    private static readonly TimeSpan SavePositionEvery = TimeSpan.FromSeconds(10);

    private readonly SemaphoreSlim _saveLock = new(1, 1);
    private bool _lastSaveFailed;
    private long _savedPosition;
    private DateTimeOffset _savedAt;

    public void StartAt(long position)
    {
        _savedPosition = position;
        _savedAt = time.GetUtcNow();
        _lastSaveFailed = false;
    }

    public async Task<bool> Save(long revision, SaveReason reason)
    {
        await _saveLock.WaitAsync();

        try
        {
            if (_lastSaveFailed)
            {
                return true;
            }

            var (cursors, position) = queue.TakeUnsavedProgress();

            if (cursors.Count == 0 && !ShouldSavePosition(position, reason))
            {
                return true;
            }

            _lastSaveFailed = true;

            var progress = new HandlerProgress(handlerName, workerId, revision, position, cursors);

            if (!await store.SaveHandlerProgress(progress, CancellationToken.None))
            {
                return false;
            }

            _lastSaveFailed = false;
            _savedPosition = position;
            _savedAt = time.GetUtcNow();

            return true;
        }
        finally
        {
            _saveLock.Release();
        }
    }

    public async Task ForgetIdleStreams()
    {
        if (!queue.HasManyStreams)
        {
            return;
        }

        await _saveLock.WaitAsync();

        try
        {
            queue.ForgetIdleStreams();
        }
        finally
        {
            _saveLock.Release();
        }
    }

    private bool ShouldSavePosition(long position, SaveReason reason)
    {
        if (position == _savedPosition)
        {
            return false;
        }

        return reason switch
        {
            SaveReason.Stopping => true,
            SaveReason.NothingLeftToDo => time.GetUtcNow() - _savedAt >= SavePositionEvery,
            _ => false
        };
    }
}
