namespace PulseSharp;

/// <summary>The name of a stream, such as <c>Sale-7f3a</c>. Events of one stream are handled in order.</summary>
public abstract record StreamName
{
    /// <summary>The name as it is saved.</summary>
    public abstract string Value();

    /// <summary>Makes a stream name from text.</summary>
    public static StreamName From(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);

        return new PlainStreamName(value);
    }

    /// <summary>Lets you use text as a stream name.</summary>
    public static implicit operator StreamName(string value)
    {
        return From(value);
    }

    /// <summary>The name as it is saved.</summary>
    public sealed override string ToString()
    {
        return Value();
    }

    private sealed record PlainStreamName(string Name) : StreamName
    {
        public override string Value()
        {
            return Name;
        }
    }
}
