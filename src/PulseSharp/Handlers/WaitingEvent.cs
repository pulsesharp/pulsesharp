using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal sealed class WaitingEvent(StreamQueue stream, StoredEvent storedEvent)
{
    public StreamQueue Stream { get; } = stream;

    public long GlobalPosition { get; } = storedEvent.GlobalPosition;

    public StoredEvent? StoredEvent { get; set; } = storedEvent;

    public bool IsDone { get; set; }
}
