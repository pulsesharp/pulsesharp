namespace PulseSharp.Stores;

internal interface IListeningStore : IPulseStore
{
    bool IsListening { get; }

    Task ListenForChanges(Action changed, CancellationToken cancellationToken);

    Task<WorkStatus> RenewLeasesAndCheckForWork(WorkQuery query, CancellationToken cancellationToken);

    Task<DateTimeOffset?> FindNextJobTime(IReadOnlySet<string> jobNames, CancellationToken cancellationToken);
}
