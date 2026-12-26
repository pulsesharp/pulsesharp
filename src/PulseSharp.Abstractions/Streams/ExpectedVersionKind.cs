namespace PulseSharp;

/// <summary>The kinds of check that <see cref="ExpectedVersion"/> can make.</summary>
public enum ExpectedVersionKind
{
    /// <summary>No check.</summary>
    Any = 0,

    /// <summary>The stream has no events yet.</summary>
    NoStream = 1,

    /// <summary>The stream has at least one event.</summary>
    StreamExists = 2,

    /// <summary>The last event is at an exact position.</summary>
    Exactly = 3
}
