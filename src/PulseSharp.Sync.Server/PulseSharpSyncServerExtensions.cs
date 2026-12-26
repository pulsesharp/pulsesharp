using Microsoft.Extensions.DependencyInjection;
using PulseSharp.Sync.Server;

namespace PulseSharp;

/// <summary>Adds the server side of sync.</summary>
public static class PulseSharpSyncServerExtensions
{
    /// <summary>Lets devices sync with this app. Add the address with <c>app.MapPulseSharpSync()</c>.</summary>
    public static PulseSharpBuilder UseSyncServer(this PulseSharpBuilder pulse, Action<SyncServerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(pulse);
        ArgumentNullException.ThrowIfNull(configure);

        if (pulse.Services.Any(descriptor => descriptor.ServiceType == typeof(SyncServerSetup)))
        {
            throw new InvalidOperationException("The sync server was added twice. Call UseSyncServer once.");
        }

        var options = new SyncServerOptions();

        configure(options);

        if (options.Nodes.Count == 0 && options.NodeFromUser is null)
        {
            throw new InvalidOperationException(
                "The sync server needs to know who may sync: add server.AllowNode(\"till-1\", key), or server.NodeFrom(user => ...)."
            );
        }

        if (!options.PushIsConfigured)
        {
            throw new InvalidOperationException(
                "The sync server must say which streams devices may write, so a device can never write into the server's own streams. "
                + "Add server.PushStreams(node => [\"Sale-\" + node + \"-\"]), or server.PushAnyStream() to allow every stream."
            );
        }

        if (options.MaxBatchSize < 1)
        {
            throw new InvalidOperationException("The sync server: MaxBatchSize must be at least 1.");
        }

        pulse.Services.AddSingleton(new SyncServerSetup(options, () => pulse.Node));

        return pulse;
    }
}
