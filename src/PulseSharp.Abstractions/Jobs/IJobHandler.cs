namespace PulseSharp;

/// <summary>Runs one type of job. A job can run twice after a crash, so make it safe to repeat.</summary>
public interface IJobHandler<in TJob>
    where TJob : notnull
{
    /// <summary>Runs one job. When it throws, the job is tried again later.</summary>
    Task Handle(TJob job, JobContext context, CancellationToken cancellationToken);
}
