namespace PulseSharp.Handlers;

internal sealed class StreamQueue(string name)
{
    public string Name { get; } = name;

    public Queue<WaitingEvent> WaitingEvents { get; } = new();

    public WaitingEvent? CurrentEvent { get; set; }

    public long Position { get; set; }

    public CursorState State { get; set; } = CursorState.Active;

    public int Attempts { get; set; }

    public DateTimeOffset? RetryAt { get; set; }

    public bool IsBusy { get; set; }

    public bool IsUpToDate => State == CursorState.Active;

    public HandlerCursor ToCursor(string handlerName, string? lastError = null)
    {
        return new HandlerCursor(handlerName, Name, Position, State, Attempts, lastError, RetryAt);
    }
}
