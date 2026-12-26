using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PulseSharp;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Adds PulseSharp to an app.</summary>
public static class PulseSharpServiceCollectionExtensions
{
    /// <summary>Adds PulseSharp with a store and your handlers.</summary>
    public static IServiceCollection AddPulseSharp(this IServiceCollection services, Action<PulseSharpBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        if (services.Any(descriptor => descriptor.ServiceType == typeof(IPulse)))
        {
            throw new InvalidOperationException("AddPulseSharp was called twice. Configure PulseSharp in a single call.");
        }

        var builder = new PulseSharpBuilder(services);

        configure(builder);

        var settings = builder.BuildSettings();
        var store = builder.ChosenStore();
        var signal = new WakeUpSignal();

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(settings);
        services.AddSingleton(new EventJobNames(builder.EventNames, builder.JobNames));
        services.AddSingleton(builder.Json);
        services.AddSingleton(store);
        services.AddSingleton(signal);
        services.AddSingleton<IPulse, Pulse>();
        services.AddSingleton<IPulseControl, PulseControl>();

        services.AddHostedService(provider => new PulseStarter(
            settings,
            store,
            signal,
            provider,
            provider.GetRequiredService<TimeProvider>(),
            provider.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance
        ));

        return services;
    }
}
