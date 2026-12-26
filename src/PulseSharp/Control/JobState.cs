namespace PulseSharp;

/// <summary>The state of a job.</summary>
public enum JobState
{
    /// <summary>Waiting to run.</summary>
    Pending = 0,

    /// <summary>Running now.</summary>
    Running = 1,

    /// <summary>The last try failed. It runs again at <see cref="JobInfo.RunAt"/>.</summary>
    Retrying = 2,

    /// <summary>Done.</summary>
    Succeeded = 3,

    /// <summary>All tries failed. Run it again with <see cref="IPulseControl.RetryJob"/>.</summary>
    Failed = 4,

    /// <summary>Cancelled.</summary>
    Canceled = 5
}
