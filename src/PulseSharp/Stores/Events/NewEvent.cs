namespace PulseSharp.Stores;

internal sealed record NewEvent(
    Guid EventId,
    string Stream,
    string EventName,
    byte[] Data,
    string Origin,
    DateTimeOffset EmittedAt,
    byte[]? Metadata = null
);
