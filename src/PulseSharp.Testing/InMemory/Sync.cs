using PulseSharp.Stores;

namespace PulseSharp.Testing.InMemory;

internal sealed partial class InMemoryStore
{
    private readonly Dictionary<(string Remote, SyncDirection Direction), long> _syncPositions = [];

    public Task<int> AppendReplicated(IReadOnlyList<NewEvent> events, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            var saved = 0;

            foreach (var newEvent in events.Where(newEvent => !_eventIds.Contains(newEvent.EventId)))
            {
                AddEvent(newEvent);
                saved++;
            }

            return Task.FromResult(saved);
        }
    }

    public Task<EventPage> ReadForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(storedEvent => Matches(storedEvent, query), query.AfterPosition, query.MaxCount);
    }

    public Task<int> CountForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            var count = _events
                .Skip((int)query.AfterPosition)
                .Where(storedEvent => Matches(storedEvent, query))
                .Take(query.MaxCount)
                .Count();

            return Task.FromResult(count);
        }
    }

    public Task<long> LoadSyncPosition(string remote, SyncDirection direction, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            return Task.FromResult(_syncPositions.GetValueOrDefault((remote, direction)));
        }
    }

    public Task SaveSyncPosition(string remote, SyncDirection direction, long position, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            _syncPositions[(remote, direction)] = position;
        }

        return Task.CompletedTask;
    }

    private static bool Matches(StoredEvent storedEvent, SyncQuery query)
    {
        return (query.Origin is null || storedEvent.Origin == query.Origin)
            && (query.ExceptOrigin is null || storedEvent.Origin != query.ExceptOrigin)
            && (query.StreamPrefixes.Count == 0 || query.StreamPrefixes.Any(prefix => storedEvent.Stream.StartsWith(prefix, StringComparison.Ordinal)));
    }
}
