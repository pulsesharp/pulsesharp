using System.Data.Common;

namespace PulseSharp;

/// <summary>Extra choices for one <c>Enqueue</c>.</summary>
public sealed class EnqueueOptions
{
    /// <summary>The earliest time the job may run. The default is now.</summary>
    public DateTimeOffset? RunAt { get; init; }

    /// <summary>Saves the job together with your own data. It runs after the commit.</summary>
    public DbTransaction? Transaction { get; init; }

    /// <summary>Small facts that are saved next to the job, for example who asked for it. Up to 20.</summary>
    public IReadOnlyDictionary<string, string>? Metadata { get; init; }
}
