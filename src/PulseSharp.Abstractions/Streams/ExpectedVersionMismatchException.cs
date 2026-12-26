namespace PulseSharp;

/// <summary>Somebody else changed the stream, so nothing was saved. Read it again and retry.</summary>
public sealed class ExpectedVersionMismatchException : Exception
{
    /// <summary>Creates the exception.</summary>
    public ExpectedVersionMismatchException(string stream, ExpectedVersion expected, long actualPosition)
        : base(CreateMessage(stream, expected, actualPosition))
    {
        Stream = stream;
        Expected = expected;
        ActualPosition = actualPosition;
    }

    /// <summary>The name of the stream.</summary>
    public string Stream { get; }

    /// <summary>What was expected.</summary>
    public ExpectedVersion Expected { get; }

    /// <summary>The place of the last event in the stream, or 0 when it has none.</summary>
    public long ActualPosition { get; }

    private static string CreateMessage(string stream, ExpectedVersion expected, long actualPosition)
    {
        var expectation = expected.Kind switch
        {
            ExpectedVersionKind.NoStream => "no events",
            ExpectedVersionKind.StreamExists => "at least one event",
            ExpectedVersionKind.Exactly => $"its last event at position {expected.Position}",
            _ => "any state"
        };

        return $"Stream '{stream}' was expected to have {expectation}, but its last event is at position {actualPosition}.";
    }
}
