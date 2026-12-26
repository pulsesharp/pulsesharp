namespace PulseSharp.Testing;

/// <summary>Knows what was emitted and enqueued in a test. The checks in <see cref="PulseAssertions"/> use it.</summary>
public interface IRecordedPulse
{
    /// <summary>The events, in order.</summary>
    IReadOnlyList<EmittedEvent> Events { get; }

    /// <summary>The jobs, in order.</summary>
    IReadOnlyList<EnqueuedJob> Jobs { get; }
}
