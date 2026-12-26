namespace PulseSharp.Sync.Server;

internal sealed record SyncServerSetup(SyncServerOptions Options, Func<string> Node);
