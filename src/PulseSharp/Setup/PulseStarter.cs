using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp.Handlers;
using PulseSharp.Helpers;
using PulseSharp.Jobs;
using PulseSharp.Stores;

namespace PulseSharp;

internal sealed class PulseStarter(
    Settings settings,
    IPulseStore store,
    WakeUpSignal signal,
    IServiceProvider services,
    TimeProvider time,
    ILoggerFactory loggerFactory
) : BackgroundService
{
    public override async Task StartAsync(CancellationToken cancellationToken)
    {
        await UiThread.Leave();

        await store.Initialize(cancellationToken);
        await base.StartAsync(cancellationToken);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var logger = loggerFactory.CreateLogger("PulseSharp");

        Log.Ready(logger, store.GetType().Name, settings.Node, settings.Handlers.Count, settings.Jobs.Count);

        var workerId = $"{settings.Node}:{Guid.NewGuid():N}";

        var running = settings.Handlers
            .Select(handler => new HandlerRunner(handler, store, signal, workerId, settings, services, time, logger))
            .Select(runner => runner.Run(stoppingToken))
            .ToList();

        if (settings.Jobs.Count > 0)
        {
            running.Add(new JobRunner(store, signal, workerId, settings, services, time, logger).Run(stoppingToken));
        }

        if (store is IListeningStore listeningStore)
        {
            running.Add(ListenForChanges(listeningStore, logger, stoppingToken));
            running.Add(new WorkChecker(listeningStore, signal, workerId, settings, time, logger).Run(stoppingToken));
        }

        return Task.WhenAll(running);
    }

    private async Task ListenForChanges(IListeningStore listeningStore, ILogger logger, CancellationToken stoppingToken)
    {
        await Task.Yield();

        try
        {
            await listeningStore.ListenForChanges(signal.Notify, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            Log.ListenerError(logger, exception);
        }
    }
}
