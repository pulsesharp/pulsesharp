namespace PulseSharp.Testing;

/// <summary>An event that was emitted in a test.</summary>
public sealed record EmittedEvent(object Event, string Stream, EmitOptions Options);
