using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PulseSharp.Stores;
using PulseSharp.Sync;

namespace PulseSharp;

/// <summary>Adds sync between a device and a server.</summary>
public static class PulseSharpSyncExtensions
{
    /// <summary>Syncs with a server in the background. The app keeps working offline. Use one app instance per node.</summary>
    public static PulseSharpBuilder UseSync(this PulseSharpBuilder pulse, Action<SyncOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(pulse);
        ArgumentNullException.ThrowIfNull(configure);

        if (pulse.Services.Any(descriptor => descriptor.ServiceType == typeof(IPulseSync)))
        {
            throw new InvalidOperationException("Sync was added twice. Call UseSync once.");
        }

        var options = new SyncOptions();

        configure(options);
        Validate(options);

        pulse.Services.AddSingleton(provider => new SyncService(
            options,
            () => pulse.Node,
            provider.GetRequiredService<IPulseStore>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetRequiredService<WakeUpSignal>(),
            (provider.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance).CreateLogger("PulseSharp.Sync")
        ));

        pulse.Services.AddSingleton<IPulseSync>(provider => provider.GetRequiredService<SyncService>());
        pulse.Services.AddHostedService(provider => provider.GetRequiredService<SyncService>());

        return pulse;
    }

    private static void Validate(SyncOptions options)
    {
        if (options.Server is not { IsAbsoluteUri: true, Scheme: "https" or "http" })
        {
            throw new InvalidOperationException("Sync needs the server address, for example https://cloud.example.com/pulse/sync.");
        }

        if (options is { Push: false, Pull: false })
        {
            throw new InvalidOperationException("Sync has nothing to do: Push and Pull are both off.");
        }

        if (options.Interval <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("Sync: Interval must be greater than zero.");
        }

        if (options.BatchSize is < 1 or > 1000)
        {
            throw new InvalidOperationException("Sync: BatchSize must be between 1 and 1000.");
        }

        if (options.PullStreams.Any(string.IsNullOrWhiteSpace))
        {
            throw new InvalidOperationException("Sync: PullStreams must not contain an empty prefix.");
        }
    }
}
