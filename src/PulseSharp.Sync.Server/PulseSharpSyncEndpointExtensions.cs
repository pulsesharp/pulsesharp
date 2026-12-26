using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PulseSharp.Stores;
using PulseSharp.Sync.Server;

namespace Microsoft.AspNetCore.Builder;

/// <summary>Adds the sync address to an ASP.NET Core app.</summary>
public static class PulseSharpSyncEndpointExtensions
{
    /// <summary>Adds the address that devices sync with. Call <c>UseSyncServer</c> first.</summary>
    public static IEndpointConventionBuilder MapPulseSharpSync(this IEndpointRouteBuilder endpoints, string pattern = "/pulse/sync")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(pattern);

        var setup = endpoints.ServiceProvider.GetService<SyncServerSetup>() ?? throw new InvalidOperationException(
            "Add the sync server first: call pulse.UseSyncServer(...) inside AddPulseSharp."
        );

        var store = endpoints.ServiceProvider.GetRequiredService<IPulseStore>();
        var logger = endpoints.ServiceProvider.GetRequiredService<ILoggerFactory>().CreateLogger("PulseSharp.Sync.Server");
        var endpoint = new SyncEndpoint(setup.Options, store, setup.Node, logger);
        var group = endpoints.MapGroup(pattern);
        group.MapGet("info", endpoint.Info);
        group.MapPost("push", endpoint.Push);
        group.MapGet("pull", endpoint.Pull);

        return group;
    }
}

