using System.Collections.ObjectModel;

namespace PulseSharp;

/// <summary>What a handler can know about the event it gets.</summary>
public sealed class EventContext
{
    /// <summary>The unique id of the event, the same on every node.</summary>
    public required Guid EventId { get; init; }

    /// <summary>The name the event is saved under.</summary>
    public required string EventName { get; init; }

    /// <summary>The stream of the event.</summary>
    public required string Stream { get; init; }

    /// <summary>The place of the event in its stream, starting at 1.</summary>
    public required long StreamPosition { get; init; }

    /// <summary>The node that emitted the event, for example <c>till-1</c>.</summary>
    public required string Origin { get; init; }

    /// <summary>When the event was emitted.</summary>
    public required DateTimeOffset EmittedAt { get; init; }

    /// <summary>The metadata the event was emitted with. Empty when there is none.</summary>
    public IReadOnlyDictionary<string, string> Metadata { get; init; } = ReadOnlyDictionary<string, string>.Empty;

    /// <summary>The name of the handler that gets the event.</summary>
    public required string HandlerName { get; init; }

    /// <summary>1 for the first try, 2 for the first retry.</summary>
    public required int Attempt { get; init; }
}
