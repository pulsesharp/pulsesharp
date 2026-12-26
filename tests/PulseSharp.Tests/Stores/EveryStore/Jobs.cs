using System.Text;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests
{
    private static readonly IReadOnlySet<string> Import = Names("ImportProducts");

    [Fact]
    public async Task ClaimsDueJobsByTimeAndThenInTheOrderTheyWereAdded()
    {
        var names = new Dictionary<Guid, string>
        {
            [await AddJob(Now.AddMinutes(-1))] = "third",
            [await AddJob(Now.AddMinutes(-5))] = "first",
            [await AddJob(Now)] = "fourth",
            [await AddJob(Now.AddHours(1))] = "not due",
            [await AddJob(Now.AddMinutes(-5))] = "second",
            [await AddJob(Now)] = "fifth"
        };

        var claimed = await ClaimEveryDueJob();

        Assert.Equal(["first", "second", "third", "fourth", "fifth"], claimed.Select(job => names[job.JobId]));
        Assert.All(claimed, job => Assert.Equal((JobState.Running, 1), (job.State, job.Attempts)));
    }

    [Fact]
    public async Task ClaimsAnAbandonedJobBeforeAWaitingJob()
    {
        var abandoned = await AddJob(Now);
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromMinutes(1), None);
        await AddJob(Now);

        var job = await Store.ClaimNextJob(Import, "worker-b", Now.AddMinutes(2), TimeSpan.FromMinutes(1), None);

        Assert.Equal((abandoned, 2), (job!.JobId, job.Attempts));
    }

    [Fact]
    public async Task AddsAPendingJob()
    {
        var id = await AddJob(data: "{\"file\":\"products.csv\"}");

        var job = (await Store.GetJob(id, None))!;

        Assert.Equal((JobState.Pending, 0, Now), (job.State, job.Attempts, job.EnqueuedAt));
        Assert.Contains("products.csv", Encoding.UTF8.GetString(job.Data), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(4, false)]
    [InlineData(5, true)]
    public async Task ClaimsAJobOnlyWhenItsRunAtHasCome(int minutes, bool isClaimed)
    {
        await AddJob(Now.AddMinutes(5));

        var job = await Store.ClaimNextJob(Import, "worker-a", Now.AddMinutes(minutes), TimeSpan.FromHours(1), None);

        Assert.Equal(isClaimed, job is not null);
    }

    [Fact]
    public async Task ClaimsOnlyJobsWithAGivenName()
    {
        await AddJob();

        var job = await Store.ClaimNextJob(Names("OtherJob"), "worker-a", Now, TimeSpan.FromMinutes(1), None);

        Assert.Null(job);
    }

    [Fact]
    public async Task LetsAnotherWorkerClaimAJobWhoseLeaseExpired()
    {
        var id = await AddJob();
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromSeconds(30), None);

        var taken = await Store.ClaimNextJob(Import, "worker-b", Now.AddSeconds(31), TimeSpan.FromSeconds(30), None);

        Assert.Equal((id, 2, "worker-b"), (taken!.JobId, taken.Attempts, taken.LeaseOwner));
    }

    [Fact]
    public async Task KeepsAJobWithItsWorkerWhileTheLeaseLasts()
    {
        await AddJob();
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromSeconds(30), None);

        var taken = await Store.ClaimNextJob(Import, "worker-b", Now.AddSeconds(10), TimeSpan.FromSeconds(30), None);

        Assert.Null(taken);
    }

    [Fact]
    public async Task IgnoresTheResultOfAWorkerThatLostItsLease()
    {
        var id = await AddJob();
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromSeconds(30), None);
        await Store.ClaimNextJob(Import, "worker-b", Now.AddSeconds(31), TimeSpan.FromSeconds(30), None);

        await Store.CompleteJob(id, "worker-a", Now.AddSeconds(32), None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal((JobState.Running, "worker-b"), (job.State, job.LeaseOwner));
    }

    [Fact]
    public async Task DoesNotRenewTheLeaseOfAWorkerThatLostIt()
    {
        var id = await AddJob();
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromSeconds(30), None);
        await Store.ClaimNextJob(Import, "worker-b", Now.AddSeconds(31), TimeSpan.FromSeconds(30), None);

        var lease = await Store.RenewLease(id, "worker-a", Now.AddMinutes(1), None);

        Assert.False(lease.Held);
    }

    [Fact]
    public async Task SavesTheProgressOfAJob()
    {
        var id = await AddClaimedJob();

        await Store.SaveProgress(id, "worker-a", 5, 10, None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal((JobState.Running, 5, 10), (job.State, job.Done, job.Total));
    }

    [Fact]
    public async Task CompletesAJob()
    {
        var id = await AddClaimedJob();

        await Store.CompleteJob(id, "worker-a", Now.AddSeconds(5), None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal((JobState.Succeeded, Now.AddSeconds(5)), (job.State, job.FinishedAt));
        Assert.Null(job.LeaseOwner);
    }

    [Fact]
    public async Task AFailedAttemptWaitsForItsRetry()
    {
        var id = await AddClaimedJob();

        await Store.FailJobAttempt(id, "worker-a", "first error", Now.AddSeconds(2), Now, None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal((JobState.Retrying, Now.AddSeconds(2), "first error"), (job.State, job.RunAt, job.LastError));
    }

    [Fact]
    public async Task ClaimsAJobAgainForItsRetry()
    {
        var id = await AddClaimedJob();
        await Store.FailJobAttempt(id, "worker-a", "first error", Now.AddSeconds(2), Now, None);

        var job = await Store.ClaimNextJob(Import, "worker-a", Now.AddSeconds(2), TimeSpan.FromMinutes(1), None);

        Assert.Equal((id, 2), (job!.JobId, job.Attempts));
    }

    [Fact]
    public async Task AFailedAttemptWithoutARetryFailsTheJob()
    {
        var id = await AddClaimedJob();

        await Store.FailJobAttempt(id, "worker-a", "last error", null, Now.AddSeconds(3), None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal((JobState.Failed, "last error"), (job.State, job.LastError));
    }

    [Fact]
    public async Task RetryJobMakesAFailedJobPendingAgain()
    {
        var id = await AddClaimedJob();
        await Store.FailJobAttempt(id, "worker-a", "error", null, Now, None);

        var willRun = await Store.RetryJob(id, Now.AddMinutes(1), None);

        var job = (await Store.GetJob(id, None))!;
        Assert.True(willRun);
        Assert.Equal((JobState.Pending, 0, Now.AddMinutes(1)), (job.State, job.Attempts, job.RunAt));
        Assert.Null(job.LastError);
    }

    [Fact]
    public async Task RetryJobRefusesAJobThatIsStillWaiting()
    {
        var id = await AddJob();

        var willRun = await Store.RetryJob(id, Now, None);

        Assert.False(willRun);
    }

    [Fact]
    public async Task CancelsAWaitingJobAtOnce()
    {
        var id = await AddJob(Now.AddHours(1));

        var canceled = await Store.RequestCancel(id, Now, None);

        Assert.True(canceled);
        Assert.Equal(JobState.Canceled, (await Store.GetJob(id, None))!.State);
    }

    [Fact]
    public async Task TellsTheWorkerOfARunningJobThatItIsCanceled()
    {
        var id = await AddClaimedJob();

        var canceled = await Store.RequestCancel(id, Now, None);

        var lease = await Store.RenewLease(id, "worker-a", Now.AddMinutes(1), None);
        Assert.True(canceled);
        Assert.Equal(new JobOwnership(Held: true, CancelRequested: true), lease);
    }

    [Fact]
    public async Task ARunningJobIsCanceledByItsWorker()
    {
        var id = await AddClaimedJob();

        await Store.CancelRunningJob(id, "worker-a", Now.AddSeconds(1), None);

        Assert.Equal(JobState.Canceled, (await Store.GetJob(id, None))!.State);
    }

    [Fact]
    public async Task DoesNotCancelAFinishedJob()
    {
        var id = await AddClaimedJob();
        await Store.CompleteJob(id, "worker-a", Now, None);

        var canceled = await Store.RequestCancel(id, Now, None);

        Assert.False(canceled);
    }

    [Fact]
    public async Task DoesNotCancelAnUnknownJob()
    {
        var canceled = await Store.RequestCancel(Guid.NewGuid(), Now, None);

        Assert.False(canceled);
    }

    [Fact]
    public async Task ReleasingAJobDoesNotCountTheAttempt()
    {
        var id = await AddJob();
        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromMinutes(1), None);

        await Store.ReleaseJob(id, "worker-a", None);

        var job = (await Store.GetJob(id, None))!;
        Assert.Equal(JobState.Pending, job.State);
        Assert.Equal(0, job.Attempts);
    }

    [Fact]
    public async Task ListsJobsNewestFirst()
    {
        var first = await AddJob();
        var second = await AddJob();

        var jobs = await Store.GetJobs(null, 10, None);

        Assert.Equal([second, first], jobs.Select(job => job.JobId));
    }

    [Fact]
    public async Task ListsJobsInAState()
    {
        await AddClaimedJob();
        var pending = await AddJob();

        var jobs = await Store.GetJobs(JobState.Pending, 10, None);

        Assert.Equal([pending], jobs.Select(job => job.JobId));
    }

    [Fact]
    public async Task ListsNoMoreJobsThanTheLimit()
    {
        await AddJob();
        var newest = await AddJob();

        var jobs = await Store.GetJobs(null, 1, None);

        Assert.Equal([newest], jobs.Select(job => job.JobId));
    }

    [Fact]
    public async Task DeletesOnlyJobsThatSucceededOrWereCanceledBeforeTheCutoff()
    {
        var succeeded = await AddClaimedJob();
        await Store.CompleteJob(succeeded, "worker-a", Now, None);
        var failed = await AddClaimedJob();
        await Store.FailJobAttempt(failed, "worker-a", "boom", null, Now, None);
        var recent = await AddClaimedJob();
        await Store.CompleteJob(recent, "worker-a", Now.AddHours(2), None);
        var canceled = await AddJob();
        await Store.RequestCancel(canceled, Now, None);
        var pending = await AddJob(Now.AddDays(-30));

        var deleted = await Store.DeleteFinishedJobs(Now.AddHours(1), 100, None);

        var kept = await Store.GetJobs(null, 10, None);
        Assert.Equal(2, deleted);
        Assert.Equal(new[] { failed, recent, pending }.Order(), kept.Select(job => job.JobId).Order());
    }

    [Fact]
    public async Task DeletesNoMoreFinishedJobsAtOnceThanTheLimit()
    {
        await Store.RequestCancel(await AddJob(), Now, None);
        await Store.RequestCancel(await AddJob(), Now, None);

        var deleted = await Store.DeleteFinishedJobs(Now.AddHours(1), 1, None);

        Assert.Equal(1, deleted);
        Assert.Single(await Store.GetJobs(null, 10, None));
    }

    private async Task<Guid> AddJob(DateTimeOffset? runAt = null, string data = "{}")
    {
        var id = Guid.NewGuid();

        await Store.AddJob(new NewJob(id, "ImportProducts", Encoding.UTF8.GetBytes(data), Now, runAt ?? Now), null, None);

        return id;
    }

    private async Task<Guid> AddClaimedJob()
    {
        var id = await AddJob();

        await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromMinutes(1), None);

        return id;
    }

    private async Task<List<StoredJob>> ClaimEveryDueJob()
    {
        var claimed = new List<StoredJob>();

        while (await Store.ClaimNextJob(Import, "worker-a", Now, TimeSpan.FromHours(1), None) is { } job)
        {
            claimed.Add(job);
        }

        return claimed;
    }

    private static IReadOnlySet<string> Names(params string[] names)
    {
        return new HashSet<string>(names, StringComparer.Ordinal);
    }
}
