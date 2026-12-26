namespace PulseSharp;

/// <summary>Emits events and enqueues jobs.</summary>
public interface IPulse
{
    /// <summary>Saves an event and gives it to every handler.</summary>
    Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, CancellationToken cancellationToken = default)
        where TEvent : notnull;

    /// <summary>Saves an event with a check on its stream, or in your own transaction.</summary>
    Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, EmitOptions options, CancellationToken cancellationToken = default)
        where TEvent : notnull;

    /// <summary>Saves several events to one stream: all of them, or none.</summary>
    Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, CancellationToken cancellationToken = default);

    /// <summary>Saves several events to one stream with a check, or in your own transaction.</summary>
    Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, EmitOptions options, CancellationToken cancellationToken = default);

    /// <summary>Saves a job that runs in the background.</summary>
    Task<Guid> Enqueue<TJob>(TJob job, CancellationToken cancellationToken = default)
        where TJob : notnull;

    /// <summary>Saves a job that runs later, or saves it in your own transaction.</summary>
    Task<Guid> Enqueue<TJob>(TJob job, EnqueueOptions options, CancellationToken cancellationToken = default)
        where TJob : notnull;
}
