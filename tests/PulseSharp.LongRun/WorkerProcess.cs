using System.Diagnostics;
using System.Globalization;

namespace PulseSharp.LongRun;

internal sealed class WorkerProcess : IDisposable
{
    private const string ServerVariable = "PULSESHARP_LONGRUN_SERVER";
    private const double Megabyte = 1024 * 1024;

    private readonly string _name;
    private readonly Process _process;
    private TimeSpan _processorTimeSeen;
    private DateTime _seenAt = DateTime.UtcNow;

    private WorkerProcess(string name, Process process)
    {
        _name = name;
        _process = process;
    }

    public double LiveMegabytes { get; private set; }

    public double WorkingSetMegabytes => ReadUnlessStopped(() => _process.WorkingSet64 / Megabyte);

    public static string ServerFromLongRunner()
    {
        return Environment.GetEnvironmentVariable(ServerVariable) ?? throw new InvalidOperationException("A worker is started by the long run, not by hand.");
    }

    public static WorkerProcess Start(string name, string server, Action<string, string> onNumbers, Action<string> onError)
    {
        var start = new ProcessStartInfo(Environment.ProcessPath!, ["worker", name])
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            Environment = { [ServerVariable] = server }
        };

        var worker = new WorkerProcess(name, Process.Start(start)!);

        worker._process.OutputDataReceived += (_, line) => worker.Read(line.Data, onNumbers, onError);
        worker._process.ErrorDataReceived += (_, line) => worker.ReadCrash(line.Data, onError);
        worker._process.BeginOutputReadLine();
        worker._process.BeginErrorReadLine();

        return worker;
    }

    public double TakeProcessorPercent()
    {
        return ReadUnlessStopped(() =>
        {
            var now = DateTime.UtcNow;
            var percent = (_process.TotalProcessorTime - _processorTimeSeen) / (now - _seenAt) * 100;

            (_processorTimeSeen, _seenAt) = (_process.TotalProcessorTime, now);

            return percent;
        });
    }

    public async Task Kill()
    {
        _process.Kill(entireProcessTree: true);

        await _process.WaitForExitAsync();
    }

    public async Task Stop()
    {
        await _process.StandardInput.WriteLineAsync("stop");

        using var tooLong = new CancellationTokenSource(TimeSpan.FromMinutes(1));

        await _process.WaitForExitAsync(tooLong.Token);
    }

    public void Dispose()
    {
        if (!_process.HasExited)
        {
            _process.Kill(entireProcessTree: true);
        }

        _process.Dispose();
    }

    private double ReadUnlessStopped(Func<double> read)
    {
        try
        {
            _process.Refresh();

            return _process.HasExited ? 0 : read();
        }
        catch (InvalidOperationException)
        {
            return 0;
        }
    }

    private void Read(string? line, Action<string, string> onNumbers, Action<string> onError)
    {
        if (line?.StartsWith(Worker.LogPrefix, StringComparison.Ordinal) == true)
        {
            onError($"{_name}: {line[Worker.LogPrefix.Length..]}");
        }
        else if (line?.StartsWith(Worker.NumbersPrefix, StringComparison.Ordinal) == true)
        {
            var parts = line.Split('|');

            LiveMegabytes = long.Parse(parts[2], CultureInfo.InvariantCulture) / Megabyte;
            onNumbers(parts[1], parts[3]);
        }
    }

    private void ReadCrash(string? line, Action<string> onError)
    {
        if (!string.IsNullOrWhiteSpace(line))
        {
            onError($"{_name} wrote to the error output: {line}");
        }
    }
}
