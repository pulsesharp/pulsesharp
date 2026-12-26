namespace PulseSharp.Stores;

internal sealed record StoredJob(
    Guid JobId,
    string JobName,
    byte[] Data,
    JobState State,
    int Attempts,
    int Done,
    int Total,
    string? LastError,
    DateTimeOffset EnqueuedAt,
    DateTimeOffset RunAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt,
    string? LeaseOwner,
    DateTimeOffset? LeaseUntil,
    bool CancelRequested,
    byte[]? Metadata
)
{
    public bool IsClaimableAt(DateTimeOffset now)
    {
        var isDue = State is JobState.Pending or JobState.Retrying && RunAt <= now;
        var isAbandoned = State == JobState.Running && LeaseUntil < now;

        return isDue || isAbandoned;
    }

    public bool IsHeldBy(string workerId)
    {
        return State == JobState.Running && LeaseOwner == workerId;
    }

    internal JobInfo ToJobInfo()
    {
        return new JobInfo(JobId, JobName, State, Attempts, Done, Total, LastError, EnqueuedAt, RunAt, StartedAt, FinishedAt);
    }
}
