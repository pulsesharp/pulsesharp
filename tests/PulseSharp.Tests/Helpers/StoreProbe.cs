using System.Collections.Concurrent;
using System.Reflection;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

internal class StoreProbe : DispatchProxy
{
    private IPulseStore _store = null!;
    private Func<string, Failure> _fail = _ => Failure.None;

    public enum Failure
    {
        None,
        Before,
        After
    }

    public ConcurrentQueue<(string Method, object?[] Arguments)> Calls { get; } = new();

    public ConcurrentQueue<string> CallsOnTheUiThread { get; } = new();

    public static (IPulseStore Store, StoreProbe Probe) Around(IPulseStore store, Func<string, Failure>? fail = null)
    {
        var proxy = Create(typeof(IPulseStore), typeof(StoreProbe));
        var probe = (StoreProbe)proxy;
        probe._store = store;
        probe._fail = fail ?? probe._fail;

        return ((IPulseStore)proxy, probe);
    }

    public IReadOnlyList<long> ReadPositions()
    {
        return Calls.Where(call => call.Method == nameof(IPulseStore.ReadAfter)).Select(call => ((EventQuery)call.Arguments[0]!).AfterPosition).ToList();
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        Calls.Enqueue((targetMethod!.Name, args ?? []));

        if (TestUiThread.IsCurrent)
        {
            CallsOnTheUiThread.Enqueue(targetMethod.Name);
        }

        var failure = _fail(targetMethod.Name);

        if (failure == Failure.Before)
        {
            throw new IOException("The database is away (on purpose).");
        }

        var result = targetMethod.Invoke(_store, args);

        if (failure == Failure.After)
        {
            ((Task)result!).GetAwaiter().GetResult();

            throw new IOException("The connection broke after the work was done (on purpose).");
        }

        return result;
    }
}
