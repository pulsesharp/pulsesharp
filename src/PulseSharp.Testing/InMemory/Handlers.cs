using PulseSharp.Stores;

namespace PulseSharp.Testing.InMemory;

internal sealed partial class InMemoryStore
{
    private readonly Dictionary<(string HandlerName, string Stream), HandlerCursor> _cursors = [];
    private readonly Dictionary<string, HandlerEntry> _handlers = new(StringComparer.Ordinal);

    public Task<IReadOnlyList<HandlerCursor>> LoadCursors(
        string handlerName,
        IReadOnlyCollection<string> streams,
        CancellationToken cancellationToken
    )
    {
        var found = new List<HandlerCursor>();

        lock (_lock)
        {
            foreach (var stream in streams)
            {
                if (_cursors.TryGetValue((handlerName, stream), out var cursor))
                {
                    found.Add(cursor);
                }
            }
        }

        return Task.FromResult<IReadOnlyList<HandlerCursor>>(found);
    }

    public Task<IReadOnlyList<HandlerCursor>> FindCursors(CursorQuery query, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            IReadOnlyList<HandlerCursor> cursors = _cursors.Values
                .Where(cursor => cursor.HandlerName == query.HandlerName)
                .Where(cursor => query.State is null || cursor.State == query.State)
                .Where(cursor => query.AfterStream is null || string.CompareOrdinal(cursor.Stream, query.AfterStream) > 0)
                .OrderBy(cursor => cursor.Stream, StringComparer.Ordinal)
                .Take(query.MaxCount)
                .ToList();

            return Task.FromResult(cursors);
        }
    }

    public Task<bool> SaveHandlerProgress(HandlerProgress progress, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (!_handlers.TryGetValue(progress.HandlerName, out var handler)
                || handler.Revision != progress.Revision
                || handler.Owner != progress.WorkerId)
            {
                return Task.FromResult(false);
            }

            _handlers[progress.HandlerName] = handler with { Position = progress.Position };

            foreach (var cursor in progress.Cursors)
            {
                _cursors[(cursor.HandlerName, cursor.Stream)] = cursor;
            }

            return Task.FromResult(true);
        }
    }

    public Task<HandlerOwnership> LeaseHandler(
        string handlerName,
        string workerId,
        DateTimeOffset now,
        TimeSpan duration,
        CancellationToken cancellationToken
    )
    {
        lock (_lock)
        {
            var handler = _handlers.GetValueOrDefault(handlerName) ?? new HandlerEntry(null, null, 0, 0);
            var free = handler.Owner is null || handler.Owner == workerId || handler.LeaseUntil < now;

            if (free)
            {
                var revision = handler.Owner == workerId ? handler.Revision : handler.Revision + 1;

                handler = handler with { Owner = workerId, LeaseUntil = now + duration, Revision = revision };
            }

            _handlers[handlerName] = handler;

            return Task.FromResult(new HandlerOwnership(free, handler.Revision, handler.Position));
        }
    }

    public Task ReleaseHandler(string handlerName, string workerId, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_handlers.TryGetValue(handlerName, out var handler) && handler.Owner == workerId)
            {
                _handlers[handlerName] = handler with { Owner = null, LeaseUntil = null };
            }
        }

        return Task.CompletedTask;
    }

    public Task ChangeCursor(HandlerCursor cursor, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            ReviseHandler(cursor.HandlerName);
            _cursors[(cursor.HandlerName, cursor.Stream)] = cursor;
        }

        return Task.CompletedTask;
    }

    public Task<int> RetryFailedCursors(string handlerName, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            var failed = _cursors.Values
                .Where(cursor => cursor.HandlerName == handlerName && cursor.State == CursorState.Failed)
                .ToList();

            if (failed.Count > 0)
            {
                ReviseHandler(handlerName);
            }

            foreach (var cursor in failed)
            {
                _cursors[(handlerName, cursor.Stream)] = cursor with
                {
                    State = CursorState.CatchingUp,
                    Attempts = 0,
                    LastError = null,
                    RetryAt = null
                };
            }

            return Task.FromResult(failed.Count);
        }
    }

    public Task ResetHandler(string handlerName, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            ReviseHandler(handlerName);

            _handlers[handlerName] = _handlers[handlerName] with { Position = 0 };

            foreach (var key in _cursors.Keys.Where(key => key.HandlerName == handlerName).ToList())
            {
                _cursors.Remove(key);
            }
        }

        return Task.CompletedTask;
    }

    private void ReviseHandler(string handlerName)
    {
        var handler = _handlers.GetValueOrDefault(handlerName) ?? new HandlerEntry(null, null, 0, 0);

        _handlers[handlerName] = handler with { Revision = handler.Revision + 1 };
    }

    private sealed record HandlerEntry(string? Owner, DateTimeOffset? LeaseUntil, long Revision, long Position);
}
