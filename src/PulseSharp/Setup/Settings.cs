using PulseSharp.Handlers;
using PulseSharp.Jobs;

namespace PulseSharp;

internal sealed record Settings(
    string Node,
    int MaxAttempts,
    TimeSpan RetryDelay,
    TimeSpan PollInterval,
    int MaxParallelStreams,
    int MaxParallelJobs,
    TimeSpan JobLease,
    TimeSpan HandlerLease,
    TimeSpan? KeepFinishedJobs,
    TimeSpan? HandlerTimeout,
    TimeSpan? JobTimeout,
    IReadOnlyList<RegisteredHandler> Handlers,
    IReadOnlyDictionary<string, RegisteredJob> Jobs
)
{
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan MaxWaitForDatabase = TimeSpan.FromSeconds(30);

    public static readonly TimeSpan LongestWait = TimeSpan.FromHours(1);

    public static TimeSpan LeaseFor(TimeSpan pollInterval, int missedRenewals)
    {
        var lease = pollInterval * missedRenewals;
        var minimum = TimeSpan.FromSeconds(missedRenewals);

        return lease > minimum ? lease : minimum;
    }

    public TimeSpan RetryDelayFor(int attempt)
    {
        var delay = RetryDelay * Math.Pow(2, attempt - 1);

        return delay < MaxRetryDelay ? delay : MaxRetryDelay;
    }

    public TimeSpan WaitAfter(int databaseFailures)
    {
        var wait = PollInterval * Math.Pow(2, Math.Clamp(databaseFailures - 1, 0, 20));
        var longestWait = PollInterval > MaxWaitForDatabase ? PollInterval : MaxWaitForDatabase;

        return wait < longestWait ? wait : longestWait;
    }
}
