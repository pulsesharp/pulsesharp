using System.Data.Common;

namespace PulseSharp;

/// <summary>Extra choices for one <c>Emit</c>.</summary>
public sealed class EmitOptions
{
    /// <summary>What the stream must look like, or the event is not saved. The default is no check.</summary>
    public ExpectedVersion ExpectedVersion { get; init; }

    /// <summary>Saves the event together with your own data. Handlers get it after the commit.</summary>
    public DbTransaction? Transaction { get; init; }

    /// <summary>Small facts that are saved next to the event, for example who did it. Up to 20.</summary>
    public IReadOnlyDictionary<string, string>? Metadata { get; init; }
}
