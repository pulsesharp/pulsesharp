using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Jobs;

internal sealed class JobRunner(
    IPulseStore store,
    WakeUpSignal signal,
    string workerId,
    Settings settings,
    IServiceProvider services,
    TimeProvider time,
    ILogger logger
)
{
    private const int CleanUpBatchSize = 1000;
    private static readonly TimeSpan CleanUpEvery = TimeSpan.FromHours(1);
    private static readonly TimeSpan WaitForJobTakenByAnother = TimeSpan.FromMilliseconds(100);

    private readonly IReadOnlySet<string> _jobNames = settings.Jobs.Keys.ToHashSet(StringComparer.Ordinal);

    private readonly HashSet<Task> _runningJobs = [];
    private DateTimeOffset? _nextJobAt;
    private DateTimeOffset _nextCleanUpAt = DateTimeOffset.MinValue;
    private int _databaseFailures;

    public async Task Run(CancellationToken stoppingToken)
    {
        await Task.Yield();

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var wakeUp = signal.Next;

                await StartDueJobs(stoppingToken);
                await CleanUpFinishedJobs(stoppingToken);
                await WaitForWork(wakeUp, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await Task.WhenAll(_runningJobs);
        }
    }

    private async Task StartDueJobs(CancellationToken stoppingToken)
    {
        _runningJobs.RemoveWhere(task => task.IsCompleted);
        _nextJobAt = null;

        while (_runningJobs.Count < settings.MaxParallelJobs)
        {
            var job = await TryClaimNextJob(stoppingToken);

            if (job is null)
            {
                return;
            }

            _runningJobs.Add(RunJob(job, stoppingToken));
        }
    }

    private async Task CleanUpFinishedJobs(CancellationToken stoppingToken)
    {
        var now = time.GetUtcNow();

        if (settings.KeepFinishedJobs is not { } keep || now < _nextCleanUpAt)
        {
            return;
        }

        _nextCleanUpAt = now + (keep < CleanUpEvery ? keep : CleanUpEvery);

        try
        {
            var deleted = 0;
            int deletedInBatch;

            do
            {
                deletedInBatch = await store.DeleteFinishedJobs(now - keep, CleanUpBatchSize, stoppingToken);
                deleted += deletedInBatch;
            }
            while (deletedInBatch == CleanUpBatchSize);

            if (deleted > 0)
            {
                Log.FinishedJobsDeleted(logger, deleted);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            Log.JobRunnerError(logger, exception);
        }
    }

    private async Task<StoredJob?> TryClaimNextJob(CancellationToken stoppingToken)
    {
        try
        {
            var job = await store
                .ClaimNextJob(_jobNames, workerId, time.GetUtcNow(), settings.JobLease, stoppingToken);

            if (job is null && store is IListeningStore listeningStore)
            {
                _nextJobAt = await listeningStore.FindNextJobTime(_jobNames, stoppingToken);
            }

            _databaseFailures = 0;

            return job;
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            Log.JobRunnerError(logger, exception);
            _databaseFailures++;

            return null;
        }
    }

    private async Task RunJob(StoredJob job, CancellationToken stoppingToken)
    {
        await Task.Yield();

        try
        {
            await ExecuteJob(job, stoppingToken);
        }
        catch (Exception exception)
        {
            Log.JobRunnerError(logger, exception);
        }
    }

    private async Task ExecuteJob(StoredJob job, CancellationToken stoppingToken)
    {
        using var jobCancellation = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        using var stopRenewing = new CancellationTokenSource();
        var renewing = KeepLeaseWhileRunning(job.JobId, jobCancellation, stopRenewing.Token);

        try
        {
            var context = new RunningJobContext(job, store, workerId);

            await TimeLimit
                .Run(
                    token => settings.Jobs[job.JobName].Invoke(services, job.Data, context, token),
                    settings.JobTimeout,
                    settings.PollInterval * 10,
                    $"Job '{job.JobName}'",
                    "Advanced.JobTimeout",
                    time,
                    jobCancellation.Token
                );

            await store.CompleteJob(job.JobId, workerId, time.GetUtcNow(), CancellationToken.None);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            await store.ReleaseJob(job.JobId, workerId, CancellationToken.None);
        }
        catch (OperationCanceledException) when (jobCancellation.IsCancellationRequested)
        {
            await store.CancelRunningJob(job.JobId, workerId, time.GetUtcNow(), CancellationToken.None);
        }
        catch (Exception exception)
        {
            await RecordFailure(job, exception);
        }
        finally
        {
            await stopRenewing.CancelAsync();
            await renewing;
        }
    }

    private async Task KeepLeaseWhileRunning(Guid jobId, CancellationTokenSource jobCancellation, CancellationToken stopRenewing)
    {
        try
        {
            while (!stopRenewing.IsCancellationRequested)
            {
                await Task.Delay(settings.PollInterval, time, stopRenewing);

                var leaseUntil = time.GetUtcNow() + settings.JobLease;
                var lease = await store.RenewLease(jobId, workerId, leaseUntil, stopRenewing);

                if (lease.CancelRequested || !lease.Held)
                {
                    await jobCancellation.CancelAsync();

                    return;
                }
            }
        }
        catch (OperationCanceledException) when (stopRenewing.IsCancellationRequested)
        {
        }
    }

    private async Task RecordFailure(StoredJob job, Exception failure)
    {
        var now = time.GetUtcNow();
        var error = ZeroCharacter.MakeVisible(failure.ToString());

        if (job.Attempts >= settings.MaxAttempts)
        {
            Log.JobFailed(logger, failure, job.JobName, job.JobId, job.Attempts);

            await store.FailJobAttempt(job.JobId, workerId, error, null, now, CancellationToken.None);

            return;
        }

        var retryAt = now + settings.RetryDelayFor(job.Attempts);

        Log.JobWillRetry(logger, failure, job.JobName, job.JobId, job.Attempts, settings.MaxAttempts, retryAt);

        await store.FailJobAttempt(job.JobId, workerId, error, retryAt, now, CancellationToken.None);
    }

    private async Task WaitForWork(Task wakeUp, CancellationToken stoppingToken)
    {
        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var timeUp = Task.Delay(TimeUntilNextCheck(), time, stopWaiting.Token);

        await Task.WhenAny([.. _runningJobs, wakeUp, timeUp]);
        await stopWaiting.CancelAsync();

        stoppingToken.ThrowIfCancellationRequested();
    }

    private TimeSpan TimeUntilNextCheck()
    {
        if (_databaseFailures > 0 || store is not IListeningStore)
        {
            return settings.WaitAfter(_databaseFailures);
        }

        var now = time.GetUtcNow();
        var next = now + Settings.LongestWait;

        if (settings.KeepFinishedJobs is not null && _nextCleanUpAt < next)
        {
            next = _nextCleanUpAt;
        }

        if (_nextJobAt < next)
        {
            next = _nextJobAt.Value;
        }

        return next > now ? next - now : WaitForJobTakenByAnother;
    }

    private sealed class RunningJobContext(StoredJob job, IPulseStore store, string workerId) : JobContext
    {
        public override Guid JobId => job.JobId;

        public override string JobName => job.JobName;

        public override IReadOnlyDictionary<string, string> Metadata { get; } = MetadataJson.Read(job.Metadata);

        public override int Attempt => job.Attempts;

        public override Task Report(int done, int total, CancellationToken cancellationToken = default)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(done);
            ArgumentOutOfRangeException.ThrowIfNegative(total);

            return store.SaveProgress(job.JobId, workerId, done, total, cancellationToken);
        }
    }
}
