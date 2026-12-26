namespace PulseSharp.Sync;

/// <summary>How the last sync went.</summary>
/// <param name="Online">Whether the last sync reached the server and finished.</param>
/// <param name="LastSyncedAt">When a sync last finished, or <see langword="null"/>.</param>
/// <param name="LastError">Why the last sync failed, or <see langword="null"/>.</param>
/// <param name="Waiting">How many events of this device still have to be sent.</param>
public sealed record SyncStatus(bool Online, DateTimeOffset? LastSyncedAt, string? LastError, int Waiting = 0);
