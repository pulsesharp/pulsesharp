namespace PulseSharp;

/// <summary>How one job is doing.</summary>
/// <param name="Attempts">How many times the job started.</param>
/// <param name="Done">How many items are finished.</param>
/// <param name="Total">How many items there are, or 0 when unknown.</param>
/// <param name="RunAt">The earliest time the job runs, or runs again.</param>
/// <param name="StartedAt">When the last try started.</param>
/// <param name="FinishedAt">When the job succeeded, failed or was cancelled.</param>
public sealed record JobInfo(
    Guid JobId,
    string JobName,
    JobState State,
    int Attempts,
    int Done,
    int Total,
    string? LastError,
    DateTimeOffset EnqueuedAt,
    DateTimeOffset RunAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt
);
