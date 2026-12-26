namespace PulseSharp;

/// <summary>Shows how handlers and jobs are doing, and lets you retry, skip, rewind and cancel.</summary>
public interface IPulseControl
{
    /// <summary>Shows how far handlers are in each stream.</summary>
    /// <param name="handlerName">The handler, or <see langword="null"/> for all.</param>
    /// <param name="state">Only this state, or <see langword="null"/> for all.</param>
    Task<IReadOnlyList<HandlerCursor>> GetCursors(
        string? handlerName = null,
        CursorState? state = null,
        int limit = 100,
        CancellationToken cancellationToken = default
    );

    /// <summary>Tries the failed event of a stream again now.</summary>
    Task Retry(string handlerName, string stream, CancellationToken cancellationToken = default);

    /// <summary>Tries all failed streams again now, and returns how many.</summary>
    /// <param name="handlerName">The handler, or <see langword="null"/> for all.</param>
    Task<int> RetryFailed(string? handlerName = null, CancellationToken cancellationToken = default);

    /// <summary>Skips the failed event of a stream and goes on with the next one.</summary>
    Task Skip(string handlerName, string stream, CancellationToken cancellationToken = default);

    /// <summary>Lets a handler handle all events again from the start.</summary>
    Task Rewind(string handlerName, CancellationToken cancellationToken = default);

    /// <summary>Finds one job, or <see langword="null"/>.</summary>
    Task<JobInfo?> GetJob(Guid jobId, CancellationToken cancellationToken = default);

    /// <summary>Lists jobs, newest first.</summary>
    /// <param name="state">Only this state, or <see langword="null"/> for all.</param>
    Task<IReadOnlyList<JobInfo>> GetJobs(JobState? state = null, int limit = 100, CancellationToken cancellationToken = default);

    /// <summary>Cancels a job that waits or runs. Returns <see langword="false"/> when there was nothing to cancel.</summary>
    Task<bool> CancelJob(Guid jobId, CancellationToken cancellationToken = default);

    /// <summary>Runs a failed or cancelled job again. Returns <see langword="false"/> when it is neither.</summary>
    Task<bool> RetryJob(Guid jobId, CancellationToken cancellationToken = default);
}
