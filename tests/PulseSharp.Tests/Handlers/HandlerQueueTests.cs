using PulseSharp.Handlers;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class HandlerQueueTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 25, 12, 0, 0, TimeSpan.Zero);
    private readonly HandlerQueue _queue = new("recorder", 8);
    private long _position;

    [Fact]
    public void ThePositionStaysBeforeTheOldestEventThatIsNotHandled()
    {
        _queue.AddEvents(Page(Event("A", 1), Event("B", 1)));
        var older = _queue.TakeReadyStream()!;
        var newer = _queue.TakeReadyStream()!;
        _queue.TakeNextEvent(older);

        _queue.MarkSucceeded(newer, _queue.TakeNextEvent(newer)!);

        var (cursors, position) = _queue.TakeUnsavedProgress();
        Assert.Equal(0, position);
        Assert.Equal("B", Assert.Single(cursors).Stream);
    }

    [Fact]
    public void ThePositionMovesOnWhenTheOldestEventIsHandled()
    {
        _queue.AddEvents(Page(Event("A", 1), Event("B", 1), Event("C", 1)));
        var older = _queue.TakeReadyStream()!;
        var newer = _queue.TakeReadyStream()!;
        var oldest = _queue.TakeNextEvent(older)!;
        _queue.MarkSucceeded(newer, _queue.TakeNextEvent(newer)!);

        _queue.MarkSucceeded(older, oldest);

        Assert.Equal(2, _queue.TakeUnsavedProgress().Position);
    }

    [Fact]
    public void AFailureLetsThePositionMoveOnBecauseItsCursorSaysWhatIsLeft()
    {
        _queue.AddEvents(Page(Event("A", 1), Event("A", 2), Event("A", 3)));
        var stream = _queue.TakeReadyStream()!;
        _queue.MarkSucceeded(stream, _queue.TakeNextEvent(stream)!);
        _queue.TakeNextEvent(stream);
        _queue.MarkFailed(stream, "boom", Now.AddSeconds(1));

        var (cursors, position) = _queue.TakeUnsavedProgress();

        Assert.Equal(3, position);
        Assert.Equal(new HandlerCursor("recorder", "A", 1, CursorState.Retrying, 1, "boom", Now.AddSeconds(1)), Assert.Single(cursors));
        Assert.Null(_queue.TakeStreamToRead(Now));
        Assert.Same(stream, _queue.TakeStreamToRead(Now.AddSeconds(1)));
    }

    [Fact]
    public void AStreamWithTooManyWaitingEventsDoesNotHoldThePosition()
    {
        _queue.AddEvents(Page(Events("A", 500)));

        var (cursors, position) = _queue.TakeUnsavedProgress();

        Assert.Equal(500, position);
        Assert.Equal((0, CursorState.CatchingUp), (cursors[0].Position, cursors[0].State));
    }

    [Fact]
    public void AStreamWithTooManyWaitingEventsIsReadSeparatelyAfterTheOnesInMemory()
    {
        _queue.AddEvents(Page(Events("A", 500)));

        var handled = HandleEverything();

        Assert.Equal(Enumerable.Range(1, 100).Select(number => (long)number), handled.Select(storedEvent => storedEvent.StreamPosition));
        Assert.Equal("A", _queue.TakeStreamToRead(Now)!.Name);
    }

    [Fact]
    public void AStreamWithNothingLeftToReadIsUpToDateAgain()
    {
        _queue.AddEvents(Page(Events("A", 500)));
        HandleEverything();
        var stream = _queue.TakeStreamToRead(Now)!;

        _queue.AddStreamEvents(stream, []);

        Assert.Equal(CursorState.Active, Assert.Single(_queue.TakeUnsavedProgress().Cursors).State);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(150)]
    public void ReadingStopsWhileManyEventsWait(int eventsPerStream)
    {
        var read = ReadUntilThereIsNoRoom(eventsPerStream);

        Assert.InRange(read, 1000, 5000);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(150)]
    public void ReadingGoesOnWhenTheWaitingEventsAreHandled(int eventsPerStream)
    {
        ReadUntilThereIsNoRoom(eventsPerStream);

        HandleEverything();

        Assert.True(_queue.HasRoomForMore);
    }

    [Fact]
    public void AStreamKeepsItsTurnUntilItHasNoEventsLeft()
    {
        _queue.AddEvents(Page(Event("A", 1), Event("B", 1), Event("A", 2)));

        var handled = HandleEverything();

        Assert.Equal(["A1", "A2", "B1"], handled.Select(storedEvent => $"{storedEvent.Stream}{storedEvent.StreamPosition}"));
    }

    [Fact]
    public void AStreamThatIsSlowForVeryLongDoesNotHoldThePositionForEver()
    {
        StartASlowEvent();
        HandleManyEventsOfAnotherStream();

        var (cursors, position) = _queue.TakeUnsavedProgress();

        var slow = cursors.Single(cursor => cursor.Stream == "Slow");
        Assert.True(position >= 10_000, $"the position is {position}");
        Assert.Equal((0, CursorState.CatchingUp), (slow.Position, slow.State));
    }

    [Fact]
    public void AStreamThatWasSlowForVeryLongHasToCatchUp()
    {
        var (stream, slowEvent) = StartASlowEvent();
        HandleManyEventsOfAnotherStream();
        _queue.TakeUnsavedProgress();

        _queue.MarkSucceeded(stream, slowEvent);

        var slow = Assert.Single(_queue.TakeUnsavedProgress().Cursors);
        Assert.Equal((1, CursorState.CatchingUp), (slow.Position, slow.State));
    }

    [Fact]
    public void ForgetsStreamsThatHaveNothingToDo()
    {
        HandleOneEventOfManyStreams();
        _queue.TakeUnsavedProgress();

        _queue.ForgetIdleStreams();

        Assert.False(_queue.HasManyStreams);
        Assert.Equal(["S1"], _queue.FindUnknownStreams([Event("S1", 2)]));
    }

    [Fact]
    public void KeepsAStreamThatIsBeingHandled()
    {
        _queue.AddEvents(Page(Event("Busy", 1)));
        _queue.TakeNextEvent(_queue.TakeReadyStream()!);

        _queue.ForgetIdleStreams();

        Assert.Empty(_queue.FindUnknownStreams([Event("Busy", 2)]));
    }

    [Fact]
    public void KeepsAStreamWhoseProgressIsNotSaved()
    {
        _queue.AddEvents(Page(Event("Unsaved", 1)));
        HandleEverything();

        _queue.ForgetIdleStreams();

        Assert.Empty(_queue.FindUnknownStreams([Event("Unsaved", 2)]));
    }

    [Fact]
    public void HasManyStreamsWhenItIsTimeToForgetSome()
    {
        HandleOneEventOfManyStreams();

        Assert.True(_queue.HasManyStreams);
    }

    private int ReadUntilThereIsNoRoom(int eventsPerStream)
    {
        var read = 0;

        while (_queue.HasRoomForMore && read < 100_000)
        {
            _queue.AddEvents(Page(Enumerable.Range(read, 500).Select(number => Event($"S{number / eventsPerStream}", number % eventsPerStream + 1)).ToArray()));
            read += 500;
        }

        return read;
    }

    private List<StoredEvent> HandleEverything()
    {
        var handled = new List<StoredEvent>();

        while (_queue.TakeReadyStream() is { } stream)
        {
            while (_queue.TakeNextEvent(stream) is { } storedEvent)
            {
                _queue.MarkSucceeded(stream, storedEvent);
                handled.Add(storedEvent);
            }
        }

        return handled;
    }

    private (StreamQueue Stream, StoredEvent SlowEvent) StartASlowEvent()
    {
        _queue.AddEvents(Page(Event("Slow", 1)));

        var stream = _queue.TakeReadyStream()!;

        return (stream, _queue.TakeNextEvent(stream)!);
    }

    private void HandleManyEventsOfAnotherStream()
    {
        for (var number = 1; number <= 10_001; number++)
        {
            _queue.AddEvents(Page(Event("Fast", number)));
            HandleEverything();
        }
    }

    private void HandleOneEventOfManyStreams()
    {
        for (var number = 0; number < 1_000; number++)
        {
            _queue.AddEvents(Page(Event($"S{number}", 1)));
            HandleEverything();
        }
    }

    private StoredEvent[] Events(string stream, int count)
    {
        return Enumerable.Range(1, count).Select(number => Event(stream, number)).ToArray();
    }

    private static EventPage Page(params StoredEvent[] events)
    {
        return new EventPage(events, events[^1].GlobalPosition, HasMore: false);
    }

    private StoredEvent Event(string stream, long streamPosition)
    {
        return new StoredEvent(++_position, Guid.NewGuid(), stream, streamPosition, "SaleCompleted", "{}"u8.ToArray(), "till-1", Now);
    }
}
