namespace PulseSharp;

/// <summary>Where the event was saved.</summary>
/// <param name="StreamPosition">The place of the event in its stream, starting at 1.</param>
public readonly record struct EmitResult(Guid EventId, long StreamPosition);
