namespace PulseSharp;

/// <summary>How a handler is doing in one stream.</summary>
public enum CursorState
{
    /// <summary>Up to date, or handling new events.</summary>
    Active = 0,

    /// <summary>The last event failed and is tried again at <see cref="HandlerCursor.RetryAt"/>.</summary>
    Retrying = 1,

    /// <summary>The handler gave up on an event. The stream waits until you retry or skip it.</summary>
    Failed = 2,

    /// <summary>Working through many waiting events, for example after a retry.</summary>
    CatchingUp = 3
}
