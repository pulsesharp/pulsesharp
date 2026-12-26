using System.Data.Common;

namespace PulseSharp.Stores;

internal interface IPulseStore
{
    Task Initialize(CancellationToken cancellationToken);

    Task<long> Append(
        IReadOnlyList<NewEvent> events,
        ExpectedVersion expectedVersion,
        DbTransaction? transaction,
        CancellationToken cancellationToken
    );

    Task<EventPage> ReadAfter(EventQuery query, CancellationToken cancellationToken);

    Task<IReadOnlyList<StoredEvent>> ReadStream(
        string stream,
        long afterStreamPosition,
        int maxCount,
        CancellationToken cancellationToken
    );

    Task<IReadOnlyList<HandlerCursor>> LoadCursors(
        string handlerName,
        IReadOnlyCollection<string> streams,
        CancellationToken cancellationToken
    );

    Task<IReadOnlyList<HandlerCursor>> FindCursors(CursorQuery query, CancellationToken cancellationToken);

    Task<bool> SaveHandlerProgress(HandlerProgress progress, CancellationToken cancellationToken);

    Task<HandlerOwnership> LeaseHandler(
        string handlerName,
        string workerId,
        DateTimeOffset now,
        TimeSpan duration,
        CancellationToken cancellationToken
    );

    Task ReleaseHandler(string handlerName, string workerId, CancellationToken cancellationToken);

    Task ChangeCursor(HandlerCursor cursor, CancellationToken cancellationToken);

    Task<int> RetryFailedCursors(string handlerName, CancellationToken cancellationToken);

    Task ResetHandler(string handlerName, CancellationToken cancellationToken);

    Task AddJob(NewJob newJob, DbTransaction? transaction, CancellationToken cancellationToken);

    Task<StoredJob?> ClaimNextJob(
        IReadOnlySet<string> jobNames,
        string workerId,
        DateTimeOffset now,
        TimeSpan lease,
        CancellationToken cancellationToken
    );

    Task<JobOwnership> RenewLease(Guid jobId, string workerId, DateTimeOffset leaseUntil, CancellationToken cancellationToken);

    Task SaveProgress(Guid jobId, string workerId, int done, int total, CancellationToken cancellationToken);

    Task CompleteJob(Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken);

    Task FailJobAttempt(
        Guid jobId,
        string workerId,
        string error,
        DateTimeOffset? retryAt,
        DateTimeOffset now,
        CancellationToken cancellationToken
    );

    Task CancelRunningJob(Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken);

    Task ReleaseJob(Guid jobId, string workerId, CancellationToken cancellationToken);

    Task<StoredJob?> GetJob(Guid jobId, CancellationToken cancellationToken);

    Task<IReadOnlyList<StoredJob>> GetJobs(JobState? state, int limit, CancellationToken cancellationToken);

    Task<bool> RequestCancel(Guid jobId, DateTimeOffset now, CancellationToken cancellationToken);

    Task<int> DeleteFinishedJobs(DateTimeOffset finishedBefore, int maxCount, CancellationToken cancellationToken);

    Task<bool> RetryJob(Guid jobId, DateTimeOffset now, CancellationToken cancellationToken);

    Task<int> AppendReplicated(IReadOnlyList<NewEvent> events, CancellationToken cancellationToken);

    Task<EventPage> ReadForSync(SyncQuery query, CancellationToken cancellationToken);

    Task<int> CountForSync(SyncQuery query, CancellationToken cancellationToken);

    Task<long> LoadSyncPosition(string remote, SyncDirection direction, CancellationToken cancellationToken);

    Task SaveSyncPosition(string remote, SyncDirection direction, long position, CancellationToken cancellationToken);
}
