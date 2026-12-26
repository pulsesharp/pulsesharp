using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Npgsql;
using PulseSharp.PostgreSql;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class PostgreSqlWorkCheckTests : IDisposable
{
    private static readonly CancellationToken None = CancellationToken.None;
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    public void Dispose()
    {
        _schema.Dispose();
    }

    [Fact]
    public async Task AnEventThatNobodyToldAboutIsHandled()
    {
        var handled = new ConcurrentQueue<int>();
        await using var host = await StartApp(handled);
        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await Eventually.True(() => handled.Count == 1, "the first sale is handled");

        await Execute("""
            INSERT INTO "{0}".streams (stream, position) VALUES ('Sale-2', 1);
            INSERT INTO "{0}".incoming (event_id, stream, stream_position, event_name, data, origin, emitted_at)
            VALUES (gen_random_uuid(), 'Sale-2', 1, 'SaleCompleted', '{"number":2}', 'crashed', now());
            """);

        await Eventually.True(() => handled.Count == 2, "the event of the crashed app is found");
        Assert.Equal([1, 2], handled);
    }

    [Fact]
    public async Task AJobThatNobodyToldAboutRuns()
    {
        var handled = new ConcurrentQueue<int>();
        await using var host = await StartApp(handled);

        await Execute("""
            INSERT INTO "{0}".jobs (job_id, job_name, data, state, attempts, done, total, enqueued_at, run_at)
            VALUES (gen_random_uuid(), 'ImportProducts', '{"file":"prices.csv"}', 0, 0, 0, 0, now(), now());
            """);

        await Eventually.True(() => handled.Count == 1, "the job is found");
    }

    [Fact]
    public async Task AControlChangeThatNobodyToldAboutIsNoticed()
    {
        var handled = new ConcurrentQueue<int>();
        await using var host = await StartApp(handled);
        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await Eventually.True(() => host.Control.GetCursors("sales").Result.Count == 1, "the first sale is handled and saved");

        await Execute("UPDATE \"{0}\".handlers SET revision = revision + 1; UPDATE \"{0}\".cursors SET position = 0, state = 3;");

        await Eventually.True(() => handled.Count == 2, "the stream is handled again");
    }

    [Fact]
    public async Task TheHandlersOfADeadAppAreTakenOver()
    {
        var handled = new ConcurrentQueue<int>();
        await PulseSharpPostgreSql.Migrate(_schema.ConnectionString, _schema.Name);
        await Execute("INSERT INTO \"{0}\".handlers (handler_name, lease_owner, lease_until, revision) VALUES ('sales', 'dead', now() + interval '1 second', 0);");
        await using var host = await StartApp(handled);

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));

        await Eventually.True(() => handled.Count == 1, "the sale is handled when the lease has run out");
    }

    [Fact]
    public async Task APlannedJobStartsOnTime()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);
            pulse.Advanced.PollInterval = TimeSpan.FromSeconds(30);
            pulse.OnJob<ImportProducts>((_, _, _) =>
            {
                started.TrySetResult();
                return Task.CompletedTask;
            });
        });
        await Task.Delay(TimeSpan.FromMilliseconds(500));
        var clock = Stopwatch.StartNew();

        await host.Pulse.EnqueueIn(new ImportProducts("prices.csv"), TimeSpan.FromSeconds(1));

        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.InRange(clock.Elapsed.TotalSeconds, 0.95, 2.5);
    }

    [Fact]
    public async Task ThirtyHandlersWithNothingToDoAskAlmostNothing()
    {
        var application = $"idle-{Guid.NewGuid():N}";
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql($"{_schema.ConnectionString};Application Name={application}", _schema.Name);
            for (var number = 0; number < 30; number++)
            {
                pulse.On<SaleCompleted>($"handler-{number}", (_, _, _) => Task.CompletedTask);
            }
            pulse.OnJob<ImportProducts>((_, _, _) => Task.CompletedTask);
        });
        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await Task.Delay(TimeSpan.FromSeconds(4));
        using var commands = new CommandCounter(application);

        await Task.Delay(TimeSpan.FromSeconds(7));

        Assert.InRange(commands.Count, 1, 4);
    }

    [Fact]
    public async Task CheckingForWorkKeepsTheLeasesOfItsWorkerOnly()
    {
        await using var store = OpenStore();
        var now = DateTimeOffset.UtcNow;
        await store.LeaseHandler("mine", "me", now, TimeSpan.FromSeconds(10), None);
        await store.LeaseHandler("theirs", "them", now, TimeSpan.FromSeconds(10), None);

        await store.RenewLeasesAndCheckForWork(new WorkQuery(["mine", "theirs"], [], "me", now, now.AddMinutes(1)), None);

        Assert.False((await store.LeaseHandler("mine", "other", now.AddSeconds(30), TimeSpan.FromSeconds(10), None)).Held);
        Assert.True((await store.LeaseHandler("theirs", "other", now.AddSeconds(30), TimeSpan.FromSeconds(10), None)).Held);
    }

    [Theory]
    [InlineData("me", 5, false)]
    [InlineData("me", 15, false)]
    [InlineData("other", 5, false)]
    [InlineData("other", 15, true)]
    public async Task AHandlerIsFreeWhenTheLeaseOfAnotherWorkerHasRunOut(string worker, int afterSeconds, bool isFree)
    {
        await using var store = OpenStore();
        var now = DateTimeOffset.UtcNow;
        await store.LeaseHandler("sales", "me", now, TimeSpan.FromSeconds(10), None);

        var status = await store.RenewLeasesAndCheckForWork(new WorkQuery(["sales"], [], worker, now.AddSeconds(afterSeconds), now.AddMinutes(1)), None);

        Assert.Equal(isFree, status.HasFreeHandler);
    }

    [Fact]
    public async Task AHandlerThatIsBeingChangedDoesNotHoldUpTheOthers()
    {
        await using var store = OpenStore();
        var now = DateTimeOffset.UtcNow;
        await store.LeaseHandler("busy", "me", now, TimeSpan.FromSeconds(10), None);
        await store.LeaseHandler("free", "me", now, TimeSpan.FromSeconds(10), None);
        await using var connection = new NpgsqlConnection(_schema.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await using var change = new NpgsqlCommand($"UPDATE \"{_schema.Name}\".handlers SET revision = 9 WHERE handler_name = 'busy';", connection);
        await change.ExecuteNonQueryAsync();

        await store.RenewLeasesAndCheckForWork(new WorkQuery(["busy", "free"], [], "me", now, now.AddMinutes(1)), None).WaitAsync(TimeSpan.FromSeconds(3));

        Assert.False((await store.LeaseHandler("free", "other", now.AddSeconds(30), TimeSpan.FromSeconds(10), None)).Held);
    }

    [Fact]
    public async Task OnlyJobsOfThisAppCount()
    {
        await using var store = OpenStore();
        var now = DateTimeOffset.UtcNow;
        await store.AddJob(new NewJob(Guid.NewGuid(), "JobOfAnotherApp", "{}"u8.ToArray(), now, now.AddMinutes(-1)), null, None);
        await store.AddJob(new NewJob(Guid.NewGuid(), "ImportProducts", "{}"u8.ToArray(), now, now.AddMinutes(5)), null, None);

        var status = await store.RenewLeasesAndCheckForWork(new WorkQuery([], ["ImportProducts"], "me", now, now), None);
        var next = await store.FindNextJobTime(new HashSet<string> { "ImportProducts" }, None);

        Assert.Null(status.FirstDueJob);
        Assert.Equal(now.AddMinutes(5), next!.Value, TimeSpan.FromMilliseconds(1));
    }

    private PostgreSqlStore OpenStore()
    {
        return new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
    }

    private Task<TestHost> StartApp(ConcurrentQueue<int> handled)
    {
        return TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);

            pulse.On<SaleCompleted>("sales", (sale, _, _) =>
            {
                handled.Enqueue(sale.Number);

                return Task.CompletedTask;
            });

            pulse.OnJob<ImportProducts>((_, _, _) =>
            {
                handled.Enqueue(0);

                return Task.CompletedTask;
            });
        });
    }

    private async Task Execute(string sql)
    {
        await using var connection = new NpgsqlConnection(_schema.ConnectionString);
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(sql.Replace("{0}", _schema.Name, StringComparison.Ordinal), connection);

        await command.ExecuteNonQueryAsync();
    }

    private sealed class CommandCounter : IDisposable
    {
        private readonly MeterListener _listener = new();
        private int _count;

        public CommandCounter(string application)
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == "Npgsql" && instrument.Name == "db.client.operation.duration")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };

            _listener.SetMeasurementEventCallback<double>((_, _, tags, _) =>
            {
                foreach (var tag in tags)
                {
                    if (tag.Value is string text && text.Contains(application, StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref _count);

                        return;
                    }
                }
            });

            _listener.Start();
        }

        public int Count => Volatile.Read(ref _count);

        public void Dispose()
        {
            _listener.Dispose();
        }
    }
}
