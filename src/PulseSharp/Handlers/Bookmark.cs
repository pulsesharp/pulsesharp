namespace PulseSharp.Handlers;

internal sealed class Bookmark(long position)
{
    private readonly Queue<WaitingEvent> _openEvents = new();

    public long ReadPosition { get; private set; } = position;

    public long RestartPosition => FindOldestOpenEvent() is { } oldest ? oldest.GlobalPosition - 1 : ReadPosition;

    public int OpenEventCount => _openEvents.Count;

    public void Add(WaitingEvent waitingEvent)
    {
        _openEvents.Enqueue(waitingEvent);
    }

    public void MoveTo(long position)
    {
        ReadPosition = Math.Max(ReadPosition, position);
    }

    public WaitingEvent? FindOldestOpenEvent()
    {
        while (_openEvents.TryPeek(out var oldest))
        {
            if (!oldest.IsDone)
            {
                return oldest;
            }

            _openEvents.Dequeue();
        }

        return null;
    }
}
