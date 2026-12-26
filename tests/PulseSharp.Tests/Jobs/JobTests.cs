using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;

namespace PulseSharp.Tests;

public sealed record ImportProducts(string File);

[JobName("rebuild-index")]
public sealed record RebuildIndex(int Shard);

public sealed class JobTests
{
    [Fact]
    public async Task RunsAnEnqueuedJob()
    {
        JobContext? received = null;
        string? file = null;
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.OnJob<ImportProducts>((job, context, _) =>
            {
                file = job.File;
                received = context;
                return Task.CompletedTask;
            });
        });

        var id = await host.Pulse.Enqueue(new ImportProducts("products.csv"));

        var job = await WaitForJob(host, id, JobState.Succeeded);
        Assert.Equal("products.csv", file);
        Assert.Equal(id, received!.JobId);
        Assert.Equal("ImportProducts", received.JobName);
        Assert.Equal(1, received.Attempt);
        Assert.Equal(1, job.Attempts);
        Assert.NotNull(job.StartedAt);
        Assert.NotNull(job.FinishedAt);
    }

    [Fact]
    public async Task DeletesFinishedJobsButKeepsFailedOnes()
    {
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.MaxAttempts = 1;
            pulse.Advanced.KeepFinishedJobs = TimeSpan.FromMilliseconds(200);
            pulse.OnJob<ImportProducts>((job, _, _) => job.File == "broken.csv"
                ? throw new InvalidOperationException("Broken file.")
                : Task.CompletedTask);
        });

        var done = await host.Pulse.Enqueue(new ImportProducts("products.csv"));
        var broken = await host.Pulse.Enqueue(new ImportProducts("broken.csv"));

        await WaitForJob(host, done, JobState.Succeeded);
        await WaitForJob(host, broken, JobState.Failed);
        await Eventually.True(() => host.Control.GetJob(done).Result is null, "the finished job is deleted");
        await Eventually.StaysTrue(() => host.Control.GetJob(broken).Result?.State == JobState.Failed, "the failed job is kept");
    }

    [Fact]
    public async Task KeepsEveryJobWhenKeepFinishedJobsIsNull()
    {
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.Advanced.KeepFinishedJobs = null;
            pulse.OnJob<ImportProducts>((_, _, _) => Task.CompletedTask);
        });

        var done = await host.Pulse.Enqueue(new ImportProducts("products.csv"));

        await WaitForJob(host, done, JobState.Succeeded);
        await Eventually.StaysTrue(() => host.Control.GetJob(done).Result is not null, "the finished job is kept");
    }

    [Fact]
    public async Task RunsAJobHandlerClassFromDependencyInjection()
    {
        var recorder = new JobRecorder();
        await using var host = await TestHost.Start(
            pulse => pulse.AddJobHandler<RebuildIndex, RebuildIndexHandler>(),
            services => services.AddSingleton(recorder)
        );

        var id = await host.Pulse.Enqueue(new RebuildIndex(7));

        await WaitForJob(host, id, JobState.Succeeded);
        Assert.Equal(["rebuild-index:7"], recorder.Items);
    }

    [Fact]
    public async Task AJobIsPendingBeforeItsRunAt()
    {
        var ran = new Flag();
        await using var host = await StartImporter(ran.Set);

        var id = await host.Pulse.Enqueue(new ImportProducts("later.csv"), new EnqueueOptions { RunAt = DateTimeOffset.UtcNow.AddHours(1) });

        await Eventually.StaysTrue(() => host.Control.GetJob(id).Result?.State == JobState.Pending, "the job waits");
        Assert.False(ran.IsSet);
    }

    [Fact]
    public async Task AJobRunsWhenItsRunAtHasCome()
    {
        DateTimeOffset? ranAt = null;
        await using var host = await StartImporter(() => ranAt = DateTimeOffset.UtcNow);
        var runAt = DateTimeOffset.UtcNow.AddMilliseconds(400);

        var id = await host.Pulse.Enqueue(new ImportProducts("later.csv"), new EnqueueOptions { RunAt = runAt });

        await WaitForJob(host, id, JobState.Succeeded);
        Assert.True(ranAt >= runAt, $"Ran at {ranAt:O}, before {runAt:O}.");
    }

    [Fact]
    public async Task RetriesAFailingJobUntilItSucceeds()
    {
        var attempts = new ConcurrentQueue<int>();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.OnJob<ImportProducts>((_, context, _) =>
            {
                attempts.Enqueue(context.Attempt);
                if (context.Attempt < 3)
                {
                    throw new InvalidOperationException("Not yet.");
                }
                return Task.CompletedTask;
            });
        });

        var id = await host.Pulse.Enqueue(new ImportProducts("flaky.csv"));

        var job = await WaitForJob(host, id, JobState.Succeeded);
        Assert.Equal([1, 2, 3], attempts);
        Assert.Equal(3, job.Attempts);
    }

    [Fact]
    public async Task FailsAfterMaxAttempts()
    {
        await using var host = await StartBrokenImporter(new Flag());

        var id = await host.Pulse.Enqueue(new ImportProducts("bad.csv"));

        var failed = await WaitForJob(host, id, JobState.Failed);
        Assert.Equal(2, failed.Attempts);
        Assert.Contains("Bad file.", failed.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedJobRunsAgainAfterARetry()
    {
        var fixedIt = new Flag();
        await using var host = await StartBrokenImporter(fixedIt);
        var id = await host.Pulse.Enqueue(new ImportProducts("bad.csv"));
        await WaitForJob(host, id, JobState.Failed);
        fixedIt.Set();

        var willRun = await host.Control.RetryJob(id);

        var succeeded = await WaitForJob(host, id, JobState.Succeeded);
        Assert.True(willRun);
        Assert.Equal(1, succeeded.Attempts);
        Assert.Null(succeeded.LastError);
    }

    [Fact]
    public async Task SavesReportedProgress()
    {
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.OnJob<ImportProducts>(async (_, context, cancellationToken) =>
            {
                await context.Report(5, 10, cancellationToken);
                await Task.Delay(Timeout.Infinite, cancellationToken);
            });
        });

        var id = await host.Pulse.Enqueue(new ImportProducts("big.csv"));

        await Eventually.True(
            () => host.Control.GetJob(id).Result is { State: JobState.Running, Done: 5, Total: 10 },
            "the running job shows its progress"
        );
    }

    [Fact]
    public async Task CancelsARunningJob()
    {
        var started = new Flag();
        var sawCancellation = new Flag();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.OnJob<ImportProducts>(async (_, _, cancellationToken) =>
            {
                cancellationToken.Register(sawCancellation.Set);
                started.Set();
                await Task.Delay(Timeout.Infinite, cancellationToken);
            });
        });
        var id = await host.Pulse.Enqueue(new ImportProducts("endless.csv"));
        await Eventually.True(() => started.IsSet, "the job runs");

        var canceled = await host.Control.CancelJob(id);

        await WaitForJob(host, id, JobState.Canceled);
        Assert.True(canceled);
        Assert.True(sawCancellation.IsSet);
    }

    [Fact]
    public async Task CancelsAWaitingJobBeforeItRuns()
    {
        var ran = new Flag();
        await using var host = await StartImporter(ran.Set);
        var id = await host.Pulse.Enqueue(new ImportProducts("later.csv"), new EnqueueOptions { RunAt = DateTimeOffset.UtcNow.AddMilliseconds(200) });

        var canceled = await host.Control.CancelJob(id);

        await Eventually.StaysTrue(() => host.Control.GetJob(id).Result?.State == JobState.Canceled, "the job stays canceled");
        Assert.True(canceled);
        Assert.False(ran.IsSet);
    }

    [Fact]
    public async Task CancelOfAFinishedJobReturnsFalse()
    {
        await using var host = await StartImporter(() => { });
        var id = await host.Pulse.Enqueue(new ImportProducts("quick.csv"));
        await WaitForJob(host, id, JobState.Succeeded);

        var canceled = await host.Control.CancelJob(id);

        Assert.False(canceled);
    }

    [Fact]
    public async Task RetryOfASucceededJobReturnsFalse()
    {
        await using var host = await StartImporter(() => { });
        var id = await host.Pulse.Enqueue(new ImportProducts("quick.csv"));
        await WaitForJob(host, id, JobState.Succeeded);

        var willRun = await host.Control.RetryJob(id);

        Assert.False(willRun);
    }

    [Fact]
    public async Task CancelOfAnUnknownJobReturnsFalse()
    {
        await using var host = await StartImporter(() => { });

        var canceled = await host.Control.CancelJob(Guid.NewGuid());

        Assert.False(canceled);
    }

    [Fact]
    public async Task AnUnknownJobIsNull()
    {
        await using var host = await StartImporter(() => { });

        var job = await host.Control.GetJob(Guid.NewGuid());

        Assert.Null(job);
    }

    [Fact]
    public async Task RunsJobsInParallelUpToTheLimit()
    {
        var running = new Counter();
        var atTheSameTime = new ConcurrentQueue<int>();
        var finished = new Counter();
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.Advanced.MaxParallelJobs = 2;
            pulse.OnJob<ImportProducts>(async (_, _, ct) =>
            {
                atTheSameTime.Enqueue(running.Increment());
                await Task.Delay(80, ct);
                running.Decrement();
                finished.Increment();
            });
        });

        for (var number = 0; number < 6; number++)
        {
            await host.Pulse.Enqueue(new ImportProducts($"{number}.csv"));
        }

        await Eventually.True(() => finished.Value == 6, "all six jobs finish");
        Assert.Equal(2, atTheSameTime.Max());
    }

    [Fact]
    public async Task ListsJobsNewestFirst()
    {
        await using var host = await StartImporter(() => { });
        var first = await host.Pulse.Enqueue(new ImportProducts("1.csv"));
        var second = await host.Pulse.Enqueue(new ImportProducts("2.csv"));

        var jobs = await host.Control.GetJobs();

        Assert.Equal([second, first], jobs.Select(job => job.JobId));
    }

    [Fact]
    public async Task ListsOnlyTheJobsInAState()
    {
        await using var host = await StartImporter(() => { });
        var done = await host.Pulse.Enqueue(new ImportProducts("1.csv"));
        await host.Pulse.EnqueueIn(new ImportProducts("2.csv"), TimeSpan.FromHours(1));
        await WaitForJob(host, done, JobState.Succeeded);

        var succeeded = await host.Control.GetJobs(JobState.Succeeded);

        Assert.Equal(done, Assert.Single(succeeded).JobId);
    }

    [Fact]
    public async Task KeepsAJobWithoutAHandlerPending()
    {
        await using var host = await TestHost.Start(_ => { });

        var id = await host.Pulse.Enqueue(new ImportProducts("nobody.csv"));

        await Task.Delay(200);
        Assert.Equal(JobState.Pending, (await host.Control.GetJob(id))!.State);
    }

    private static Task<TestHost> StartImporter(Action onRun)
    {
        return TestHost.Start(pulse => pulse.OnJob<ImportProducts>((_, _, _) =>
        {
            onRun();

            return Task.CompletedTask;
        }));
    }

    private static Task<TestHost> StartBrokenImporter(Flag fixedIt)
    {
        return TestHost.Start(pulse =>
        {
            pulse.MaxAttempts = 2;

            pulse.OnJob<ImportProducts>((_, _, _) => fixedIt.IsSet
                ? Task.CompletedTask
                : throw new InvalidOperationException("Bad file."));
        });
    }

    private static async Task<JobInfo> WaitForJob(TestHost host, Guid id, JobState state)
    {
        JobInfo? job = null;

        await Eventually.True(
            () =>
            {
                job = host.Control.GetJob(id).Result;

                return job?.State == state;
            },
            $"job {id} is {state}"
        );

        return job!;
    }

    private sealed class JobRecorder
    {
        public ConcurrentQueue<string> Items { get; } = new();
    }

    private sealed class RebuildIndexHandler(JobRecorder recorder) : IJobHandler<RebuildIndex>
    {
        public Task Handle(RebuildIndex job, JobContext context, CancellationToken cancellationToken)
        {
            recorder.Items.Enqueue($"{context.JobName}:{job.Shard}");

            return Task.CompletedTask;
        }
    }
}
