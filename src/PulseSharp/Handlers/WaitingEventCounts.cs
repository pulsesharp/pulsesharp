namespace PulseSharp.Handlers;

internal sealed class WaitingEventCounts(int readMoreBelow)
{
    private int _readTogether;
    private int _readByStream;

    public bool HasRoomToReadTogether => _readTogether <= readMoreBelow && _readByStream <= 2 * readMoreBelow;

    public bool HasRoomToReadStreams => _readByStream <= readMoreBelow;

    public void AddReadTogether(int change)
    {
        _readTogether += change;
    }

    public void AddReadByStream(int change)
    {
        _readByStream += change;
    }

    public void Clear()
    {
        _readTogether = 0;
        _readByStream = 0;
    }
}
