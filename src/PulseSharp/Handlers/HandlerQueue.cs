using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal sealed class HandlerQueue(string handlerName, int maxParallelStreams)
{
    public const int PageSize = 500;
    public const int StreamPageSize = 100;

    private const int MaxWaitingPerStream = 100;
    private const int MaxOpenEvents = 10_000;
    private const int MaxIdleStreams = 1_000;

    private readonly Lock _lock = new();
    private readonly KnownStreams _streams = new();
    private readonly Queue<StreamQueue> _readyStreams = new();
    private readonly WaitingEventCounts _waiting = new(readMoreBelow: Math.Max(PageSize, maxParallelStreams * MaxWaitingPerStream));
    private readonly UnsavedProgress _unsavedProgress = new();
    private readonly Queue<StreamQueue> _streamsToRead = new();
    private readonly PriorityQueue<StreamQueue, DateTimeOffset> _streamsToRetry = new();
    private Bookmark _bookmark = new(0);
    private int _forgetIdleStreamsAt = MaxIdleStreams;

    public WakeUpSignal Changed { get; } = new();

    public long ReadPosition
    {
        get
        {
            lock (_lock)
            {
                return _bookmark.ReadPosition;
            }
        }
    }

    public bool HasRoomForMore
    {
        get
        {
            lock (_lock)
            {
                return _waiting.HasRoomToReadTogether;
            }
        }
    }

    public bool HasMoreToReadSeparately
    {
        get
        {
            lock (_lock)
            {
                return _streamsToRead.Count > 0;
            }
        }
    }

    public int ReadyStreamCount
    {
        get
        {
            lock (_lock)
            {
                return _readyStreams.Count;
            }
        }
    }

    public bool HasManyStreams
    {
        get
        {
            lock (_lock)
            {
                return _streams.Count >= _forgetIdleStreamsAt;
            }
        }
    }

    public DateTimeOffset? NextRetryAt
    {
        get
        {
            lock (_lock)
            {
                return _streamsToRetry.TryPeek(out _, out var retryAt) ? retryAt : null;
            }
        }
    }

    public bool HasUnsavedProgress
    {
        get
        {
            lock (_lock)
            {
                return !_unsavedProgress.IsEmpty;
            }
        }
    }

    public bool ShouldSaveProgress
    {
        get
        {
            lock (_lock)
            {
                return _unsavedProgress.ShouldBeSaved;
            }
        }
    }

    public void RestartAt(long position)
    {
        lock (_lock)
        {
            _streams.Clear();
            _readyStreams.Clear();
            _waiting.Clear();
            _unsavedProgress.Clear();
            _streamsToRead.Clear();
            _streamsToRetry.Clear();
            _bookmark = new Bookmark(position);
            _forgetIdleStreamsAt = MaxIdleStreams;
        }
    }

    public IReadOnlyCollection<string> FindUnknownStreams(IReadOnlyList<StoredEvent> events)
    {
        lock (_lock)
        {
            return events
                .Select(storedEvent => storedEvent.Stream)
                .Where(stream => !_streams.Contains(stream))
                .ToHashSet(StringComparer.Ordinal);
        }
    }

    public void AddCursors(IReadOnlyList<HandlerCursor> cursors)
    {
        lock (_lock)
        {
            foreach (var cursor in cursors.Where(cursor => !_streams.Contains(cursor.Stream)))
            {
                AddStream(cursor);
            }
        }
    }

    public void AddEvents(EventPage page)
    {
        lock (_lock)
        {
            foreach (var storedEvent in page.Events)
            {
                var stream = _streams.GetOrAdd(storedEvent.Stream);

                if (stream.IsUpToDate && storedEvent.StreamPosition > stream.Position)
                {
                    AddEvent(stream, storedEvent);
                }
            }

            _bookmark.MoveTo(page.ReadTo);

            while (_bookmark.FindOldestOpenEvent() is { } oldest && _bookmark.OpenEventCount > MaxOpenEvents)
            {
                ReadStreamSeparately(oldest.Stream);
            }
        }
    }

    public void AddStreamEvents(StreamQueue stream, IReadOnlyList<StoredEvent> events)
    {
        lock (_lock)
        {
            if (events.Count == 0)
            {
                stream.State = CursorState.Active;
                stream.Attempts = 0;
                stream.RetryAt = null;
                stream.IsBusy = false;
                _unsavedProgress.Add(stream.ToCursor(handlerName));

                return;
            }

            foreach (var storedEvent in events)
            {
                stream.WaitingEvents.Enqueue(new WaitingEvent(stream, storedEvent) { IsDone = true });
            }

            _waiting.AddReadByStream(events.Count);
            _readyStreams.Enqueue(stream);
        }
    }

    public StreamQueue? TakeStreamToRead(DateTimeOffset now)
    {
        lock (_lock)
        {
            while (_streamsToRetry.TryPeek(out var streamToRetry, out var retryAt) && retryAt <= now)
            {
                _streamsToRetry.Dequeue();
                streamToRetry.IsBusy = true;
                _streamsToRead.Enqueue(streamToRetry);
            }

            return _waiting.HasRoomToReadStreams && _streamsToRead.TryDequeue(out var stream) ? stream : null;
        }
    }

    public StreamQueue? TakeReadyStream()
    {
        lock (_lock)
        {
            return _readyStreams.TryDequeue(out var stream) ? stream : null;
        }
    }

    public StoredEvent? TakeNextEvent(StreamQueue stream)
    {
        lock (_lock)
        {
            if (stream.WaitingEvents.TryDequeue(out var waitingEvent))
            {
                ChangeWaitingCount(stream, -1);
                stream.CurrentEvent = waitingEvent;

                return waitingEvent.StoredEvent;
            }

            stream.IsBusy = !stream.IsUpToDate;

            if (stream.IsBusy)
            {
                _streamsToRead.Enqueue(stream);
                Changed.Notify();
            }

            return null;
        }
    }

    public void MarkSucceeded(StreamQueue stream, StoredEvent storedEvent)
    {
        lock (_lock)
        {
            MarkCurrentEventDone(stream);
            stream.Position = storedEvent.StreamPosition;
            stream.Attempts = 0;
            stream.RetryAt = null;

            if (!stream.IsUpToDate)
            {
                stream.State = CursorState.CatchingUp;
            }

            _unsavedProgress.Add(stream.ToCursor(handlerName));
        }
    }

    public void MarkFailed(StreamQueue stream, string error, DateTimeOffset? retryAt)
    {
        lock (_lock)
        {
            DropWaitingEvents(stream);
            MarkCurrentEventDone(stream);

            stream.Attempts++;
            stream.RetryAt = retryAt;
            stream.State = retryAt is null ? CursorState.Failed : CursorState.Retrying;
            stream.IsBusy = false;

            if (retryAt is { } nextAttemptAt)
            {
                _streamsToRetry.Enqueue(stream, nextAttemptAt);
            }

            _unsavedProgress.Add(stream.ToCursor(handlerName, error));
        }
    }

    public (IReadOnlyList<HandlerCursor> Cursors, long Position) TakeUnsavedProgress()
    {
        lock (_lock)
        {
            return (_unsavedProgress.TakeAll(), _bookmark.RestartPosition);
        }
    }

    public void ForgetIdleStreams()
    {
        lock (_lock)
        {
            _streams.ForgetStreams(IsIdle);
            _forgetIdleStreamsAt = Math.Max(MaxIdleStreams, _streams.Count * 2);
        }
    }

    private bool IsIdle(StreamQueue stream)
    {
        return stream is { IsBusy: false, State: CursorState.Active or CursorState.Failed } && !_unsavedProgress.Contains(stream.Name);
    }

    private void AddEvent(StreamQueue stream, StoredEvent storedEvent)
    {
        var waitingEvent = new WaitingEvent(stream, storedEvent);

        stream.WaitingEvents.Enqueue(waitingEvent);
        _bookmark.Add(waitingEvent);
        ChangeWaitingCount(stream, 1);

        if (!stream.IsBusy)
        {
            stream.IsBusy = true;
            _readyStreams.Enqueue(stream);
        }

        if (stream.WaitingEvents.Count >= MaxWaitingPerStream)
        {
            ReadStreamSeparately(stream);
        }
    }

    private void AddStream(HandlerCursor cursor)
    {
        var stream = _streams.GetOrAdd(cursor.Stream);
        stream.Position = cursor.Position;
        stream.State = cursor.State;
        stream.Attempts = cursor.Attempts;
        stream.RetryAt = cursor.RetryAt;

        if (cursor.State is CursorState.Retrying or CursorState.CatchingUp)
        {
            _streamsToRetry.Enqueue(stream, cursor.RetryAt ?? DateTimeOffset.MinValue);
        }
    }

    private void ReadStreamSeparately(StreamQueue stream)
    {
        foreach (var waitingEvent in stream.WaitingEvents)
        {
            waitingEvent.IsDone = true;
        }

        if (stream.CurrentEvent is { } currentEvent)
        {
            currentEvent.IsDone = true;
        }

        ChangeWaitingCount(stream, -stream.WaitingEvents.Count);
        stream.State = CursorState.CatchingUp;
        ChangeWaitingCount(stream, stream.WaitingEvents.Count);
        _unsavedProgress.Add(stream.ToCursor(handlerName));
    }

    private void ChangeWaitingCount(StreamQueue stream, int change)
    {
        var roomBefore = (_waiting.HasRoomToReadTogether, _waiting.HasRoomToReadStreams);

        if (stream.IsUpToDate)
        {
            _waiting.AddReadTogether(change);
        }
        else
        {
            _waiting.AddReadByStream(change);
        }

        if (roomBefore != (_waiting.HasRoomToReadTogether, _waiting.HasRoomToReadStreams))
        {
            Changed.Notify();
        }
    }

    private void DropWaitingEvents(StreamQueue stream)
    {
        foreach (var waitingEvent in stream.WaitingEvents)
        {
            waitingEvent.IsDone = true;
            waitingEvent.StoredEvent = null;
        }

        ChangeWaitingCount(stream, -stream.WaitingEvents.Count);
        stream.WaitingEvents.Clear();
    }

    private static void MarkCurrentEventDone(StreamQueue stream)
    {
        if (stream.CurrentEvent is { } currentEvent)
        {
            currentEvent.IsDone = true;
            currentEvent.StoredEvent = null;
            stream.CurrentEvent = null;
        }
    }
}
