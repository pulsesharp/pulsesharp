namespace PulseSharp.Stores;

internal sealed record SyncQuery(
    long AfterPosition,
    string? Origin,
    string? ExceptOrigin,
    IReadOnlyList<string> StreamPrefixes,
    int MaxCount
);
