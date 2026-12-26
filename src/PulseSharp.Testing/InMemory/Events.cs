using System.Data.Common;
using PulseSharp.Stores;

namespace PulseSharp.Testing.InMemory;

internal sealed partial class InMemoryStore
{
    private readonly List<StoredEvent> _events = [];
    private readonly HashSet<Guid> _eventIds = [];
    private readonly Dictionary<string, long> _streamPositions = new(StringComparer.Ordinal);

    public Task<long> Append(
        IReadOnlyList<NewEvent> events,
        ExpectedVersion expectedVersion,
        DbTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        lock (_lock)
        {
            var stream = events[0].Stream;
            var current = _streamPositions.GetValueOrDefault(stream);

            if (!expectedVersion.Allows(current))
            {
                throw new ExpectedVersionMismatchException(stream, expectedVersion, current);
            }

            foreach (var newEvent in events)
            {
                AddEvent(newEvent);
            }

            return Task.FromResult(_streamPositions[stream]);
        }
    }

    public Task<EventPage> ReadAfter(EventQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(storedEvent => query.EventNames.Contains(storedEvent.EventName), query.AfterPosition, query.MaxCount);
    }

    public Task<IReadOnlyList<StoredEvent>> ReadStream(
        string stream,
        long afterStreamPosition,
        int maxCount,
        CancellationToken cancellationToken
    )
    {
        lock (_lock)
        {
            IReadOnlyList<StoredEvent> events = _events
                .Where(storedEvent => storedEvent.Stream == stream && storedEvent.StreamPosition > afterStreamPosition)
                .Take(maxCount)
                .ToList();

            return Task.FromResult(events);
        }
    }

    private void AddEvent(NewEvent newEvent)
    {
        var position = _streamPositions.GetValueOrDefault(newEvent.Stream) + 1;

        _streamPositions[newEvent.Stream] = position;
        _eventIds.Add(newEvent.EventId);

        _events.Add(new StoredEvent(
            GlobalPosition: _events.Count + 1,
            EventId: newEvent.EventId,
            Stream: newEvent.Stream,
            StreamPosition: position,
            EventName: newEvent.EventName,
            Data: newEvent.Data,
            Origin: newEvent.Origin,
            EmittedAt: newEvent.EmittedAt,
            Metadata: newEvent.Metadata
        ));
    }

    private Task<EventPage> ReadPage(Func<StoredEvent, bool> matches, long after, int maxCount)
    {
        lock (_lock)
        {
            var found = new List<StoredEvent>();
            var until = Math.Min(_events.Count, after + EventPage.MaxPositionAdvancePerRead);

            for (var index = (int)after; index < until && found.Count < maxCount; index++)
            {
                if (matches(_events[index]))
                {
                    found.Add(_events[index]);
                }
            }

            return Task.FromResult(EventPage.From(found, after, maxCount, _events.Count));
        }
    }
}
