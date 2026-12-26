using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;

namespace PulseSharp.Stores;

internal sealed class WorkChecker(
    IListeningStore store,
    WakeUpSignal signal,
    string workerId,
    Settings settings,
    TimeProvider time,
    ILogger logger
)
{
    private static readonly TimeSpan CheckEvery = TimeSpan.FromSeconds(3);

    private readonly string[] _handlerNames = settings.Handlers.Select(handler => handler.Name).ToArray();
    private readonly string[] _jobNames = settings.Jobs.Keys.ToArray();

    private WorkStatus? _lastStatus;
    private int _databaseFailures;

    public async Task Run(CancellationToken cancellationToken)
    {
        await Task.Yield();

        try
        {
            while (true)
            {
                await WaitForNextCheck(cancellationToken);
                await CheckForWork(cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task CheckForWork(CancellationToken cancellationToken)
    {
        try
        {
            var now = time.GetUtcNow();
            var status = await store.RenewLeasesAndCheckForWork(new WorkQuery(_handlerNames, _jobNames, workerId, now, now + settings.HandlerLease), cancellationToken);

            if (status != _lastStatus || status.HasEventsToMove || status.HasFreeHandler)
            {
                signal.Notify();
            }

            _lastStatus = status;
            _databaseFailures = 0;
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            Log.WorkCheckError(logger, exception);

            _lastStatus = null;
            _databaseFailures++;
        }
    }

    private async Task WaitForNextCheck(CancellationToken cancellationToken)
    {
        if (_databaseFailures == 0)
        {
            await Task.Delay(store.IsListening && settings.PollInterval < CheckEvery ? CheckEvery : settings.PollInterval, time, cancellationToken);

            return;
        }

        try
        {
            await signal.Next.WaitAsync(settings.WaitAfter(_databaseFailures), time, cancellationToken);
        }
        catch (TimeoutException)
        {
        }
    }
}
