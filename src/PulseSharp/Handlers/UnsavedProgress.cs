using System.Diagnostics;

namespace PulseSharp.Handlers;

internal sealed class UnsavedProgress
{
    private const int MaxUnsavedEvents = 100;
    public static readonly TimeSpan MaxUnsavedTime = TimeSpan.FromMilliseconds(200);

    private readonly Dictionary<string, HandlerCursor> _latestCursors = new(StringComparer.Ordinal);
    private int _unsavedEvents;
    private long _lastTakenAt = Stopwatch.GetTimestamp();

    public bool IsEmpty => _latestCursors.Count == 0;

    public bool ShouldBeSaved => !IsEmpty && (_unsavedEvents >= MaxUnsavedEvents || Stopwatch.GetElapsedTime(_lastTakenAt) >= MaxUnsavedTime);

    public bool Contains(string stream)
    {
        return _latestCursors.ContainsKey(stream);
    }

    public void Add(HandlerCursor cursor)
    {
        _latestCursors[cursor.Stream] = cursor;
        _unsavedEvents++;
    }

    public List<HandlerCursor> TakeAll()
    {
        var cursors = _latestCursors.Values.ToList();

        Clear();

        return cursors;
    }

    public void Clear()
    {
        _latestCursors.Clear();
        _unsavedEvents = 0;
        _lastTakenAt = Stopwatch.GetTimestamp();
    }
}
