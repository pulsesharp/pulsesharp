namespace PulseSharp;

/// <summary>Settings that most apps never change.</summary>
public sealed class PulseSharpOptions
{
    internal PulseSharpOptions()
    {
    }

    /// <summary>How often to look for new work when nothing wakes PulseSharp. The default is 1 second.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>How many streams one handler works on at the same time. The default is 8.</summary>
    public int MaxParallelStreams { get; set; } = 8;

    /// <summary>How many jobs this app runs at the same time. The default is 4.</summary>
    public int MaxParallelJobs { get; set; } = 4;

    /// <summary>How long a handler may take for one event. The default is 5 minutes, <see langword="null"/> means no limit.</summary>
    public TimeSpan? HandlerTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>How long one run of a job may take. The default is 1 hour, <see langword="null"/> means no limit.</summary>
    public TimeSpan? JobTimeout { get; set; } = TimeSpan.FromHours(1);

    /// <summary>How long to keep finished jobs. The default is 7 days, <see langword="null"/> means forever. Failed jobs always stay.</summary>
    public TimeSpan? KeepFinishedJobs { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How events and jobs are turned into JSON. Native AOT needs your own <c>TypeInfoResolver</c>.</summary>
    public System.Text.Json.JsonSerializerOptions? JsonOptions { get; set; }
}
