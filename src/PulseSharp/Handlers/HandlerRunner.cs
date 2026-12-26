using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal sealed class HandlerRunner
{
    private readonly RegisteredHandler _handler;
    private readonly IPulseStore _store;
    private readonly WakeUpSignal _signal;
    private readonly string _workerId;
    private readonly Settings _settings;
    private readonly TimeProvider _time;
    private readonly ILogger _logger;

    private readonly HandlerQueue _queue;
    private readonly ProgressSaver _progress;
    private readonly EventReader _reader;
    private readonly EventDelivery _delivery;
    private readonly TimeSpan _checkEvery;

    private long? _revision;
    private CancellationTokenSource? _stopDelivery;
    private int _databaseFailures;

    public HandlerRunner(
        RegisteredHandler handler,
        IPulseStore store,
        WakeUpSignal signal,
        string workerId,
        Settings settings,
        IServiceProvider services,
        TimeProvider time,
        ILogger logger
    )
    {
        _handler = handler;
        _store = store;
        _signal = signal;
        _workerId = workerId;
        _settings = settings;
        _time = time;
        _logger = logger;

        _queue = new HandlerQueue(handler.Name, settings.MaxParallelStreams);
        _progress = new ProgressSaver(handler.Name, workerId, _queue, store, time);
        _reader = new EventReader(handler, _queue, _progress, store, time);
        _delivery = new EventDelivery(handler, _queue, () => SaveProgress(SaveReason.EventsHandled), settings, services, time, logger);
        _checkEvery = store is IListeningStore ? Settings.LongestWait : settings.PollInterval;
    }

    public async Task Run(CancellationToken cancellationToken)
    {
        await Task.Yield();

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var wakeUp = _signal.Next;
                var nextRetryAt = await DeliverWithLease(cancellationToken);

                await WaitForWork(wakeUp, nextRetryAt, cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }

        await TryBeforeStop(() => SaveProgress(SaveReason.Stopping));
        await TryBeforeStop(() => _store.ReleaseHandler(_handler.Name, _workerId, CancellationToken.None));
    }

    private async Task<DateTimeOffset?> DeliverWithLease(CancellationToken cancellationToken)
    {
        try
        {
            if (!await TakeOrRenewLease(cancellationToken))
            {
                _databaseFailures = 0;

                return null;
            }

            using var stopDelivery = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            using var stopRenewing = new CancellationTokenSource();

            _stopDelivery = stopDelivery;

            var renewing = KeepLeaseWhileDelivering(stopDelivery, stopRenewing.Token);

            try
            {
                await DeliverAvailableEvents(stopDelivery);

                _databaseFailures = 0;

                return _queue.NextRetryAt;
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                _revision = null;

                return _time.GetUtcNow();
            }
            finally
            {
                _stopDelivery = null;

                await stopRenewing.CancelAsync();
                await renewing;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            Log.RunnerError(_logger, exception, _handler.Name);
            _databaseFailures++;
            _revision = null;

            return null;
        }
    }

    private async Task<bool> TakeOrRenewLease(CancellationToken cancellationToken)
    {
        var lease = await RequestLease(cancellationToken);

        while (lease.Held && _revision != lease.Revision)
        {
            await StartFromSavedProgress(lease, cancellationToken);

            lease = await RequestLease(cancellationToken);
        }

        if (!lease.Held)
        {
            _revision = null;
        }

        return lease.Held;
    }

    private Task<HandlerOwnership> RequestLease(CancellationToken cancellationToken)
    {
        return _store.LeaseHandler(_handler.Name, _workerId, _time.GetUtcNow(), _settings.HandlerLease, cancellationToken);
    }

    private async Task KeepLeaseWhileDelivering(CancellationTokenSource stopDelivery, CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_settings.PollInterval, _time, stoppingToken);

                var lease = await RequestLease(stoppingToken);

                if (!lease.Held || lease.Revision != _revision)
                {
                    await stopDelivery.CancelAsync();

                    return;
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                Log.RunnerError(_logger, exception, _handler.Name);
            }
        }
    }

    private async Task StartFromSavedProgress(HandlerOwnership lease, CancellationToken cancellationToken)
    {
        await _reader.StartAt(lease.Position, cancellationToken);

        _progress.StartAt(lease.Position);
        _revision = lease.Revision;
    }

    private async Task DeliverAvailableEvents(CancellationTokenSource stopDelivery)
    {
        var workers = new List<Task>();

        _reader.CheckForNewEvents();

        try
        {
            while (true)
            {
                stopDelivery.Token.ThrowIfCancellationRequested();

                var wakeUp = _signal.Next;
                var queueChanged = _queue.Changed.Next;

                await _reader.ReadMoreEvents(stopDelivery.Token);
                await RemoveFinishedWorkers(workers);

                StartWorkers(workers, stopDelivery.Token);

                if (!_reader.HasMoreToRead || !_queue.HasRoomForMore)
                {
                    if (workers.Count > 0)
                    {
                        await WaitForProgress(workers, wakeUp, queueChanged, stopDelivery.Token);
                    }
                    else if (!_reader.HasMoreToRead && !_queue.HasMoreToReadSeparately)
                    {
                        return;
                    }
                }

                if (_queue.ShouldSaveProgress)
                {
                    await SaveProgress(SaveReason.EventsHandled);
                }
            }
        }
        catch
        {
            await stopDelivery.CancelAsync();

            throw;
        }
        finally
        {
            await Task.WhenAll(workers).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await SaveProgress(SaveReason.NothingLeftToDo);
        }
    }

    private void StartWorkers(List<Task> workers, CancellationToken cancellationToken)
    {
        var freeWorkers = _settings.MaxParallelStreams - workers.Count;
        var workersToStart = Math.Min(_queue.ReadyStreamCount, freeWorkers);

        for (var started = 0; started < workersToStart; started++)
        {
            workers.Add(Task.Run(() => _delivery.DeliverReadyStreams(cancellationToken), CancellationToken.None));
        }
    }

    private static async Task RemoveFinishedWorkers(List<Task> workers)
    {
        foreach (var finishedWorker in workers.Where(worker => worker.IsCompleted).ToList())
        {
            workers.Remove(finishedWorker);

            await finishedWorker;
        }
    }

    private async Task WaitForProgress(List<Task> workers, Task wakeUp, Task queueChanged, CancellationToken cancellationToken)
    {
        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var timeUp = Task.Delay(TimeUntilNextStep(), _time, stopWaiting.Token);

        await Task.WhenAny([.. workers, wakeUp, queueChanged, timeUp]);
        await stopWaiting.CancelAsync();

        if (wakeUp.IsCompleted || _reader.TimeSinceLastRead >= _settings.PollInterval)
        {
            _reader.CheckForNewEvents();
        }
    }

    private TimeSpan TimeUntilNextStep()
    {
        var wait = TimeUntilRetry(_queue.NextRetryAt, _settings.PollInterval);

        if (_queue.HasUnsavedProgress && UnsavedProgress.MaxUnsavedTime < wait)
        {
            wait = UnsavedProgress.MaxUnsavedTime;
        }

        return wait > TimeSpan.Zero ? wait : TimeSpan.Zero;
    }

    private async Task SaveProgress(SaveReason reason)
    {
        if (_revision is not { } revision)
        {
            return;
        }

        var isStillOurs = await _progress.Save(revision, reason);

        if (!isStillOurs && _stopDelivery is { } stopDelivery)
        {
            await stopDelivery.CancelAsync();
        }
    }

    private async Task TryBeforeStop(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Exception exception)
        {
            Log.RunnerError(_logger, exception, _handler.Name);
        }
    }

    private async Task WaitForWork(Task wakeUp, DateTimeOffset? nextRetryAt, CancellationToken cancellationToken)
    {
        var wait = _databaseFailures > 0 ? _settings.WaitAfter(_databaseFailures) : TimeUntilRetry(nextRetryAt, _checkEvery);

        if (wait <= TimeSpan.Zero)
        {
            return;
        }

        using var stopWaiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var timeUp = Task.Delay(wait, _time, stopWaiting.Token);

        await Task.WhenAny(wakeUp, timeUp);
        await stopWaiting.CancelAsync();

        cancellationToken.ThrowIfCancellationRequested();
    }

    private TimeSpan TimeUntilRetry(DateTimeOffset? nextRetryAt, TimeSpan longestWait)
    {
        if (nextRetryAt is not { } retryAt)
        {
            return longestWait;
        }

        var untilRetry = retryAt - _time.GetUtcNow();

        return untilRetry < longestWait ? untilRetry : longestWait;
    }
}
