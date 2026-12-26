namespace PulseSharp.LongRun;

internal sealed class WorkerPair(string server, Action<string, string> onNumbers, Action<string> onError) : IDisposable
{
    public static readonly IReadOnlyList<string> Names = ["worker-1", "worker-2"];

    private readonly Dictionary<string, WorkerProcess> _workers = Names.ToDictionary(
        name => name,
        name => WorkerProcess.Start(name, server, onNumbers, onError)
    );

    public IReadOnlyList<WorkerProcess> All => Names.Select(Of).ToList();

    public WorkerProcess Of(string name)
    {
        lock (_workers)
        {
            return _workers[name];
        }
    }

    public void StartAgain(string name)
    {
        lock (_workers)
        {
            _workers[name].Dispose();
            _workers[name] = WorkerProcess.Start(name, server, onNumbers, onError);
        }
    }

    public void Dispose()
    {
        foreach (var worker in All)
        {
            worker.Dispose();
        }
    }
}
