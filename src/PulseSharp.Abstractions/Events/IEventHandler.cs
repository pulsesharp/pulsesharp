namespace PulseSharp;

/// <summary>Handles one type of event. An event can come twice after a crash, so make it safe to repeat.</summary>
public interface IEventHandler<in TEvent>
    where TEvent : notnull
{
    /// <summary>Handles one event. When it throws, the event is tried again later.</summary>
    Task Handle(TEvent @event, EventContext context, CancellationToken cancellationToken);
}
