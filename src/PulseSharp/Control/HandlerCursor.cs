namespace PulseSharp;

/// <summary>How far one handler is in one stream.</summary>
/// <param name="Position">The place of the last event that is done, or 0.</param>
/// <param name="Attempts">How many times the current event failed.</param>
/// <param name="RetryAt">When the current event is tried again.</param>
public sealed record HandlerCursor(
    string HandlerName,
    string Stream,
    long Position,
    CursorState State,
    int Attempts,
    string? LastError,
    DateTimeOffset? RetryAt
);
