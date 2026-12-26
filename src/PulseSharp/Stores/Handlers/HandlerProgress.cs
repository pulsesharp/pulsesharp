namespace PulseSharp.Stores;

internal sealed record HandlerProgress(
    string HandlerName,
    string WorkerId,
    long Revision,
    long Position,
    IReadOnlyList<HandlerCursor> Cursors
);
