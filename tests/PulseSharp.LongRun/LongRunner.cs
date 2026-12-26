using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace PulseSharp.LongRun;

internal sealed class LongRunner(LongRunOptions options)
{
    private const double MaxMemoryGrowth = 10;
    private static readonly TimeSpan TimeToRecover = TimeSpan.FromSeconds(60);

    private readonly ConcurrentDictionary<string, WaitTimes> _waitsByTrouble = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<string> _unexpectedErrors = new();
    private readonly List<double> _liveMemoryInSecondHalf = [];
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly string _table = Path.Combine(options.Folder, "minutes.csv");

    private volatile string _trouble = "calm";
    private DateTime _errorsExpectedUntil = DateTime.MinValue;
    private long _expectedErrors;
    private long _stoppedStreamsRetried;

    private bool IsSecondHalf => _clock.Elapsed.TotalMinutes >= options.Minutes / 2.0;

    public async Task<bool> Run()
    {
        Directory.CreateDirectory(options.Folder);

        await using var database = new TestDatabase(options.Server);
        await database.Create();

        using var app = await StartApp(database);
        var traffic = new Traffic(app.Services.GetRequiredService<IPulse>(), database, options.DocumentsPerSecond, ReadError);
        var proof = new Proof(database, traffic);

        using var workers = new WorkerPair(options.Server, ReadNumbers, ReadError);
        using var stop = new CancellationTokenSource(TimeSpan.FromMinutes(options.Minutes));

        Say($"Started. {options.Minutes} minutes, {options.DocumentsPerSecond} documents per second, trouble every {options.TroubleEvery.TotalSeconds} s.");

        var working = traffic.Run(stop.Token);
        var reporting = ReportEveryMinute(database, traffic, proof, workers, stop.Token);

        await LetThingsGoWrong(new Troubles(traffic, database, workers, options.FloodSize), stop.Token);
        await Task.WhenAll(working, reporting);

        Say("Nothing new is saved any more. Waiting until everything is handled.");

        var catchUpTime = await proof.WaitUntilEverythingIsHandled();
        var checks = await proof.CheckEverything();
        var passed = await WriteResult([.. checks, .. CheckHealth(workers)], catchUpTime, database);

        foreach (var worker in workers.All)
        {
            await worker.Stop();
        }

        if (passed)
        {
            await app.StopAsync(CancellationToken.None);
            await database.Drop();
        }
        else
        {
            Say("The database is kept, so you can look into it.");
        }

        return passed;
    }

    private static async Task<IHost> StartApp(TestDatabase database)
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Logging.ClearProviders();

        builder.Services.AddPulseSharp(pulse =>
        {
            database.AddTo(pulse);
            pulse.Node = "app";
        });

        var host = builder.Build();
        await host.StartAsync();

        return host;
    }

    private async Task LetThingsGoWrong(Troubles troubles, CancellationToken stop)
    {
        for (var turn = 0; !stop.IsCancellationRequested; turn++)
        {
            var trouble = troubles.All[turn % troubles.All.Count];

            if (trouble.RestartsAWorker && IsSecondHalf)
            {
                continue;
            }

            var next = Task.Delay(options.TroubleEvery, CancellationToken.None);

            await LetHappen(trouble);
            await Task.WhenAny(next, Task.Delay(Timeout.Infinite, stop));
        }
    }

    private async Task LetHappen(Trouble trouble)
    {
        Say(trouble.Name);
        _trouble = trouble.Name;

        if (trouble.ErrorsAreExpected)
        {
            _errorsExpectedUntil = DateTime.MaxValue;
        }

        try
        {
            await trouble.Happen();
        }
        catch (Exception exception)
        {
            ReadError($"long run: {exception}".ReplaceLineEndings(" "));
        }

        if (trouble.ErrorsAreExpected)
        {
            _errorsExpectedUntil = DateTime.UtcNow + TimeToRecover;
        }
    }

    private void ReadNumbers(string waits, string retried)
    {
        _waitsByTrouble.GetOrAdd(_trouble, _ => new WaitTimes()).Add(waits);

        Interlocked.Add(ref _stoppedStreamsRetried, long.Parse(retried, CultureInfo.InvariantCulture));
    }

    private void ReadError(string error)
    {
        if (DateTime.UtcNow <= _errorsExpectedUntil)
        {
            Interlocked.Increment(ref _expectedErrors);

            return;
        }

        _unexpectedErrors.Enqueue($"{_clock.Elapsed:hh\\:mm\\:ss} during '{_trouble}': {error}");
        Say($"UNEXPECTED ERROR {error}");
    }

    private async Task ReportEveryMinute(TestDatabase database, Traffic traffic, Proof proof, WorkerPair workers, CancellationToken stop)
    {
        await File.WriteAllTextAsync(_table, "minute,trouble,events_saved,not_handled_yet,connections,database_mb,failed_tries,unexpected_errors,worker1_mb,worker1_live_mb,worker1_cpu,worker2_mb,worker2_live_mb,worker2_cpu\n", CancellationToken.None);

        while (!stop.IsCancellationRequested)
        {
            await Task.WhenAny(Task.Delay(TimeSpan.FromMinutes(1), CancellationToken.None), Task.Delay(Timeout.Infinite, stop));

            var unhandled = await TryCount(proof.CountUnhandled);
            var connections = await TryCount(database.CountConnections);
            var megabytes = await TryCount(database.Size) / (1024 * 1024);
            var memory = string.Join(',', workers.All.Select(worker => string.Create(CultureInfo.InvariantCulture, $"{worker.WorkingSetMegabytes:0},{worker.LiveMegabytes:0.0},{worker.TakeProcessorPercent():0}")));

            if (IsSecondHalf)
            {
                _liveMemoryInSecondHalf.Add(workers.All.Max(worker => worker.LiveMegabytes));
            }

            await File.AppendAllTextAsync(_table, $"{(int)_clock.Elapsed.TotalMinutes},{_trouble},{traffic.SavedEvents},{unhandled},{connections},{megabytes},{traffic.FailedTries},{_unexpectedErrors.Count},{memory}\n", CancellationToken.None);

            Say($"{traffic.SavedEvents:N0} events saved, {unhandled:N0} not handled yet, {connections} connections, {megabytes:N0} MB on disk, workers (MB, live MB, CPU %): {memory}");
        }
    }

    private static async Task<long> TryCount(Func<Task<long>> count)
    {
        try
        {
            return await count();
        }
        catch (Exception exception) when (exception is Npgsql.NpgsqlException or TimeoutException or IOException)
        {
            return -1;
        }
    }

    private IReadOnlyList<Check> CheckHealth(WorkerPair workers)
    {
        var known = _liveMemoryInSecondHalf.Where(megabytes => megabytes > 0).ToList();
        var quarter = Math.Max(1, known.Count / 4);
        var growth = known.Count < 2 ? double.NaN : known.TakeLast(quarter).Average() - known.Take(quarter).Average();

        return
        [
            new Check("Memory does not grow", growth < MaxMemoryGrowth, string.Create(CultureInfo.InvariantCulture, $"live memory changed by {growth:0.0} MB in the second half; now {string.Join(" and ", workers.All.Select(worker => $"{worker.LiveMegabytes:0.0} MB"))}")),
            new Check("No errors except during an outage", _unexpectedErrors.IsEmpty, $"{_unexpectedErrors.Count:N0} unexpected, {_expectedErrors:N0} during outages")
        ];
    }

    private async Task<bool> WriteResult(IReadOnlyList<Check> checks, TimeSpan catchUpTime, TestDatabase database)
    {
        var passed = checks.All(check => check.Passed);
        var text = new StringBuilder();

        text.AppendLine(CultureInfo.InvariantCulture, $"# Long run: {(passed ? "passed" : "FAILED")}");
        text.AppendLine();
        text.AppendLine(CultureInfo.InvariantCulture, $"{options.Minutes} minutes on {DateTime.Now:yyyy-MM-dd}. {options.DocumentsPerSecond} documents per second, trouble every {options.TroubleEvery.TotalSeconds} s.");
        text.AppendLine();
        text.AppendLine("| Check | Result | Details |");
        text.AppendLine("|---|---|---|");

        foreach (var check in checks)
        {
            text.AppendLine($"| {check.Name} | {(check.Passed ? "passed" : "**FAILED**")} | {check.Detail} |");
        }

        text.AppendLine();
        text.AppendLine($"After the last event, everything was handled in {catchUpTime.TotalSeconds:0} s. {_stoppedStreamsRetried:N0} streams stopped and were retried. The database has {await database.Size() / (1024 * 1024):N0} MB.");
        text.AppendLine();
        text.AppendLine("How long the events waited, from saved to handled:");
        text.AppendLine();
        text.AppendLine("| While | Events | Half within | 99% within | Slowest within |");
        text.AppendLine("|---|---|---|---|---|");

        foreach (var (trouble, waits) in _waitsByTrouble.OrderBy(waits => waits.Key, StringComparer.Ordinal))
        {
            text.AppendLine($"| {trouble} | {waits.Total:N0} | {waits.Describe(0.5)} | {waits.Describe(0.99)} | {waits.Describe(1)} |");
        }

        if (!_unexpectedErrors.IsEmpty)
        {
            text.AppendLine();
            text.AppendLine("Unexpected errors:");
            text.AppendLine();

            foreach (var error in _unexpectedErrors.Take(50))
            {
                text.AppendLine($"- {error}");
            }
        }

        var file = Path.Combine(options.Folder, "result.md");

        await File.WriteAllTextAsync(file, text.ToString());

        Say($"{(passed ? "PASSED" : "FAILED")}. See {file}.");
        Console.WriteLine(text);

        return passed;
    }

    private void Say(string text)
    {
        Console.WriteLine($"{_clock.Elapsed:hh\\:mm\\:ss}  {text}");
    }
}
