using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Handlers;

internal sealed class EventDelivery(
    RegisteredHandler handler,
    HandlerQueue queue,
    Func<Task> saveProgress,
    Settings settings,
    IServiceProvider services,
    TimeProvider time,
    ILogger logger
)
{
    public async Task DeliverReadyStreams(CancellationToken cancellationToken)
    {
        while (queue.TakeReadyStream() is { } stream)
        {
            await DeliverStream(stream, cancellationToken);
        }
    }

    private async Task DeliverStream(StreamQueue stream, CancellationToken cancellationToken)
    {
        while (queue.TakeNextEvent(stream) is { } storedEvent)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var failure = await TryHandle(stream, storedEvent, cancellationToken);

            if (failure is not null)
            {
                RecordFailure(stream, storedEvent, failure);

                await saveProgress();

                return;
            }

            queue.MarkSucceeded(stream, storedEvent);

            if (queue.ShouldSaveProgress)
            {
                await saveProgress();
            }
        }
    }

    private async Task<Exception?> TryHandle(StreamQueue stream, StoredEvent storedEvent, CancellationToken cancellationToken)
    {
        var context = new EventContext
        {
            EventId = storedEvent.EventId,
            EventName = storedEvent.EventName,
            Stream = storedEvent.Stream,
            StreamPosition = storedEvent.StreamPosition,
            Origin = storedEvent.Origin,
            EmittedAt = storedEvent.EmittedAt,
            Metadata = MetadataJson.Read(storedEvent.Metadata),
            HandlerName = handler.Name,
            Attempt = stream.Attempts + 1
        };

        try
        {
            var invokeHandler = handler.InvokerFor(storedEvent.EventName);

            await TimeLimit
                .Run(
                    token => invokeHandler(services, storedEvent.Data, context, token),
                    settings.HandlerTimeout,
                    settings.PollInterval * 10,
                    $"Handler '{handler.Name}'",
                    "Advanced.HandlerTimeout",
                    time,
                    cancellationToken
                );

            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            return exception;
        }
    }

    private void RecordFailure(StreamQueue stream, StoredEvent storedEvent, Exception failure)
    {
        var attempt = stream.Attempts + 1;
        var error = ZeroCharacter.MakeVisible(failure.ToString());

        if (attempt >= settings.MaxAttempts)
        {
            Log.HandlerStopped(logger, failure, handler.Name, storedEvent.EventId, storedEvent.Stream, attempt);
            queue.MarkFailed(stream, error, null);

            return;
        }

        var retryAt = time.GetUtcNow() + settings.RetryDelayFor(attempt);

        Log.HandlerWillRetry(
            logger,
            failure,
            handler.Name,
            storedEvent.EventId,
            storedEvent.Stream,
            attempt,
            settings.MaxAttempts,
            retryAt
        );

        queue.MarkFailed(stream, error, retryAt);
    }
}
