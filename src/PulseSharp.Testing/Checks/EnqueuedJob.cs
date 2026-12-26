namespace PulseSharp.Testing;

/// <summary>A job that was enqueued in a test.</summary>
/// <param name="RunAt">The earliest time it may run, or <see langword="null"/> for now.</param>
public sealed record EnqueuedJob(object Job, DateTimeOffset? RunAt, EnqueueOptions Options);
