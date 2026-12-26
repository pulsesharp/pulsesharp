using System.Collections.ObjectModel;

namespace PulseSharp;

/// <summary>What a job handler can know about its job, and how it reports progress.</summary>
public abstract class JobContext
{
    /// <summary>The id that <c>Enqueue</c> returned.</summary>
    public abstract Guid JobId { get; }

    /// <summary>The name the job is saved under.</summary>
    public abstract string JobName { get; }

    /// <summary>The metadata the job was enqueued with. Empty when there is none.</summary>
    public virtual IReadOnlyDictionary<string, string> Metadata => ReadOnlyDictionary<string, string>.Empty;

    /// <summary>1 for the first try, 2 for the first retry.</summary>
    public abstract int Attempt { get; }

    /// <summary>Saves how far the job is. Call it every few items, not for each one.</summary>
    public abstract Task Report(int done, int total, CancellationToken cancellationToken = default);
}
