namespace PulseSharp.Sync;

/// <summary>Shows how sync is going, and can start it at once.</summary>
public interface IPulseSync
{
    /// <summary>How the last sync went.</summary>
    SyncStatus Status { get; }

    /// <summary>Syncs now. It doesn't throw when the server is away: look at the status it returns.</summary>
    Task<SyncStatus> SyncNow(CancellationToken cancellationToken = default);

    /// <summary>Raised when the status changes. It runs on a background thread, not on the UI thread.</summary>
    event Action<SyncStatus>? StatusChanged;
}
