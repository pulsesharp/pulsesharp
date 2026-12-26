using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal sealed class EventReader(RegisteredHandler handler, HandlerQueue queue, ProgressSaver progress, IPulseStore store, TimeProvider time)
{
    private const int CursorPageSize = 1000;

    private DateTimeOffset _lastReadAt;

    public bool HasMoreToRead { get; private set; }

    public TimeSpan TimeSinceLastRead => time.GetUtcNow() - _lastReadAt;

    public async Task StartAt(long position, CancellationToken cancellationToken)
    {
        queue.RestartAt(position);

        await LoadCursors(CursorState.Retrying, cancellationToken);
        await LoadCursors(CursorState.CatchingUp, cancellationToken);
    }

    public void CheckForNewEvents()
    {
        HasMoreToRead = true;
    }

    public async Task ReadMoreEvents(CancellationToken cancellationToken)
    {
        if (HasMoreToRead && queue.HasRoomForMore)
        {
            await progress.ForgetIdleStreams();

            var page = await ReadPage(queue.ReadPosition, cancellationToken);

            queue.AddEvents(page);
            HasMoreToRead = page.HasMore;
            _lastReadAt = time.GetUtcNow();
        }

        while (queue.TakeStreamToRead(time.GetUtcNow()) is { } stream)
        {
            var events = await ReadStreamEvents(stream, cancellationToken);

            queue.AddStreamEvents(stream, events);
        }
    }

    private async Task LoadCursors(CursorState state, CancellationToken cancellationToken)
    {
        string? afterStream = null;

        while (true)
        {
            var query = new CursorQuery(handler.Name, state, afterStream, CursorPageSize);
            var cursors = await store.FindCursors(query, cancellationToken);

            queue.AddCursors(cursors);

            if (cursors.Count < CursorPageSize)
            {
                return;
            }

            afterStream = cursors[^1].Stream;
        }
    }

    private async Task<EventPage> ReadPage(long afterPosition, CancellationToken cancellationToken)
    {
        var query = new EventQuery(afterPosition, handler.EventNames, HandlerQueue.PageSize);
        var page = await store.ReadAfter(query, cancellationToken);

        var unknownStreams = queue.FindUnknownStreams(page.Events);

        if (unknownStreams.Count > 0)
        {
            queue.AddCursors(await store.LoadCursors(handler.Name, unknownStreams, cancellationToken));
        }

        return page;
    }

    private async Task<IReadOnlyList<StoredEvent>> ReadStreamEvents(StreamQueue stream, CancellationToken cancellationToken)
    {
        var afterPosition = stream.Position;

        while (true)
        {
            var events = await store.ReadStream(stream.Name, afterPosition, HandlerQueue.StreamPageSize, cancellationToken);
            var eventsToHandle = events.Where(storedEvent => handler.Handles(storedEvent.EventName)).ToList();

            if (eventsToHandle.Count > 0 || events.Count < HandlerQueue.StreamPageSize)
            {
                return eventsToHandle;
            }

            afterPosition = events[^1].StreamPosition;
        }
    }
}
