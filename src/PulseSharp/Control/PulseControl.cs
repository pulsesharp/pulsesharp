using PulseSharp.Handlers;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp;

internal sealed class PulseControl(
    Settings settings,
    IPulseStore store,
    WakeUpSignal signal,
    TimeProvider time
) : IPulseControl
{
    private const int StreamPageSize = 100;

    public async Task<JobInfo?> GetJob(Guid jobId, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        var job = await store.GetJob(jobId, cancellationToken);

        return job?.ToJobInfo();
    }

    public async Task<IReadOnlyList<JobInfo>> GetJobs(JobState? state = null, int limit = 100, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);

        var jobs = await store.GetJobs(state, limit, cancellationToken);

        return jobs.Select(job => job.ToJobInfo()).ToList();
    }

    public async Task<bool> CancelJob(Guid jobId, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        return await store.RequestCancel(jobId, time.GetUtcNow(), cancellationToken);
    }

    public async Task<bool> RetryJob(Guid jobId, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        if (!await store.RetryJob(jobId, time.GetUtcNow(), cancellationToken))
        {
            return false;
        }

        signal.Notify();

        return true;
    }

    public async Task<IReadOnlyList<HandlerCursor>> GetCursors(
        string? handlerName = null,
        CursorState? state = null,
        int limit = 100,
        CancellationToken cancellationToken = default
    )
    {
        await UiThread.Leave();

        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);

        var cursors = new List<HandlerCursor>();

        foreach (var name in NamesOf(handlerName).Order(StringComparer.Ordinal))
        {
            var query = new CursorQuery(name, state, null, limit - cursors.Count);

            if (query.MaxCount == 0)
            {
                break;
            }

            cursors.AddRange(await store.FindCursors(query, cancellationToken));
        }

        return cursors;
    }

    public async Task Retry(string handlerName, string stream, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        var cursor = await LoadExistingCursor(FindHandler(handlerName), stream, cancellationToken);

        await Change(CatchUpFrom(cursor, cursor.Position), cancellationToken);
    }

    public async Task<int> RetryFailed(string? handlerName = null, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        var retried = 0;

        foreach (var name in NamesOf(handlerName))
        {
            retried += await store.RetryFailedCursors(name, cancellationToken);
        }

        signal.Notify();

        return retried;
    }

    public async Task Skip(string handlerName, string stream, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        var handler = FindHandler(handlerName);

        var cursor = await LoadExistingCursor(handler, stream, cancellationToken);

        var waitingEvent = await FindNextEventToHandle(handler, cursor, cancellationToken)
            ?? throw new InvalidOperationException($"Handler '{handlerName}' has no waiting event in stream '{stream}'.");

        await Change(CatchUpFrom(cursor, waitingEvent.StreamPosition), cancellationToken);
    }

    public async Task Rewind(string handlerName, CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        await store.ResetHandler(FindHandler(handlerName).Name, cancellationToken);

        signal.Notify();
    }

    private async Task Change(HandlerCursor cursor, CancellationToken cancellationToken)
    {
        await store.ChangeCursor(cursor, cancellationToken);

        signal.Notify();
    }

    private async Task<HandlerCursor> LoadExistingCursor(RegisteredHandler handler, string stream, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);

        var cursors = await store.LoadCursors(handler.Name, [stream], cancellationToken);

        return cursors.Count > 0
            ? cursors[0]
            : throw new InvalidOperationException($"Handler '{handler.Name}' has no cursor for stream '{stream}'.");
    }

    private async Task<StoredEvent?> FindNextEventToHandle(RegisteredHandler handler, HandlerCursor cursor, CancellationToken cancellationToken)
    {
        var afterPosition = cursor.Position;

        while (true)
        {
            var events = await store.ReadStream(cursor.Stream, afterPosition, StreamPageSize, cancellationToken);
            var eventToHandle = events.FirstOrDefault(storedEvent => handler.Handles(storedEvent.EventName));

            if (eventToHandle is not null || events.Count < StreamPageSize)
            {
                return eventToHandle;
            }

            afterPosition = events[^1].StreamPosition;
        }
    }

    private IEnumerable<string> NamesOf(string? handlerName)
    {
        return handlerName is null
            ? settings.Handlers.Select(handler => handler.Name)
            : [FindHandler(handlerName).Name];
    }

    private RegisteredHandler FindHandler(string handlerName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(handlerName);

        return settings.Handlers.FirstOrDefault(handler => handler.Name == handlerName)
            ?? throw new ArgumentException($"No handler is named '{handlerName}'.", nameof(handlerName));
    }

    private static HandlerCursor CatchUpFrom(HandlerCursor cursor, long position)
    {
        return cursor with { Position = position, State = CursorState.CatchingUp, Attempts = 0, LastError = null, RetryAt = null };
    }
}
