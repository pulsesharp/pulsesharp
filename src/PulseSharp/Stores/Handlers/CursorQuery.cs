namespace PulseSharp.Stores;

internal sealed record CursorQuery(
    string HandlerName,
    CursorState? State,
    string? AfterStream,
    int MaxCount
);
