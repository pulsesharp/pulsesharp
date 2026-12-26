namespace PulseSharp.Stores;

internal sealed record NewJob(
    Guid JobId,
    string JobName,
    byte[] Data,
    DateTimeOffset EnqueuedAt,
    DateTimeOffset RunAt,
    byte[]? Metadata = null
);
