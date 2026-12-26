using System.Reflection;

namespace PulseSharp;

/// <summary>Short ways to emit events and enqueue jobs.</summary>
public static class PulseExtensions
{
    /// <summary>Saves an event to the stream named after its type, so all events of this type stay in order.</summary>
    public static Task<EmitResult> Emit<TEvent>(this IPulse pulse, TEvent @event, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.Emit(DefaultStream<TEvent>.Name, @event, cancellationToken);
    }

    /// <summary>Saves a job that runs after a delay.</summary>
    public static Task<Guid> EnqueueIn<TJob>(this IPulse pulse, TJob job, TimeSpan delay, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.Enqueue(job, new EnqueueOptions { RunAt = DateTimeOffset.UtcNow + delay }, cancellationToken);
    }

    /// <summary>Saves a job that runs at a given time.</summary>
    public static Task<Guid> EnqueueAt<TJob>(this IPulse pulse, TJob job, DateTimeOffset runAt, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.Enqueue(job, new EnqueueOptions { RunAt = runAt }, cancellationToken);
    }

    /// <summary>Saves several events to one stream: all of them, or none.</summary>
    public static Task<EmitResult> EmitAll(this IPulse pulse, StreamName stream, params object[] events)
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.EmitAll(stream, events);
    }

    private static class DefaultStream<TEvent>
    {
        public static readonly StreamName Name = StreamName.From(
            typeof(TEvent).GetCustomAttribute<EventNameAttribute>()?.Name ?? typeof(TEvent).Name
        );
    }
}
