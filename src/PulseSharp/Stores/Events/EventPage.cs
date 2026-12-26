namespace PulseSharp.Stores;

internal sealed record EventPage(IReadOnlyList<StoredEvent> Events, long ReadTo, bool HasMore)
{
    public const int MaxPositionAdvancePerRead = 500_000;

    public static EventPage From(IReadOnlyList<StoredEvent> events, long after, int maxCount, long newest)
    {
        var last = events.Count > 0 ? events[^1].GlobalPosition : after;
        var readTo = events.Count == maxCount ? last : Math.Max(last, Math.Min(newest, after + MaxPositionAdvancePerRead));

        return new EventPage(events, readTo, events.Count == maxCount || readTo < newest);
    }
}
