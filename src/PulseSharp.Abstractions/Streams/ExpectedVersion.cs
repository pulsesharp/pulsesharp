namespace PulseSharp;

/// <summary>What a stream must look like for an event to be saved, so two changes at once don't mix.</summary>
public readonly record struct ExpectedVersion
{
    /// <summary>No check.</summary>
    public static readonly ExpectedVersion Any = new(ExpectedVersionKind.Any, 0);

    /// <summary>The stream has no events yet.</summary>
    public static readonly ExpectedVersion NoStream = new(ExpectedVersionKind.NoStream, 0);

    /// <summary>The stream has at least one event.</summary>
    public static readonly ExpectedVersion StreamExists = new(ExpectedVersionKind.StreamExists, 0);

    private ExpectedVersion(ExpectedVersionKind kind, long position)
    {
        Kind = kind;
        Position = position;
    }

    /// <summary>The kind of check.</summary>
    public ExpectedVersionKind Kind { get; }

    /// <summary>The place the last event must have, for <see cref="Exactly"/>. Otherwise 0.</summary>
    public long Position { get; }

    /// <summary>Whether a stream with its last event at this position passes the check. 0 means no events.</summary>
    public bool Allows(long currentPosition)
    {
        return Kind switch
        {
            ExpectedVersionKind.NoStream => currentPosition == 0,
            ExpectedVersionKind.StreamExists => currentPosition > 0,
            ExpectedVersionKind.Exactly => currentPosition == Position,
            _ => true
        };
    }

    /// <summary>The last event is at exactly this position.</summary>
    public static ExpectedVersion Exactly(long position)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(position, 1);

        return new ExpectedVersion(ExpectedVersionKind.Exactly, position);
    }
}
