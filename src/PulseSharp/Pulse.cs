using PulseSharp.Helpers;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace PulseSharp;

internal sealed class Pulse(
    IPulseStore store,
    WakeUpSignal signal,
    EventJobNames names,
    Json json,
    Settings settings,
    TimeProvider time
) : IPulse
{
    private static readonly EmitOptions DefaultEmitOptions = new();
    private static readonly EnqueueOptions DefaultEnqueueOptions = new();

    public Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        return Emit(stream, @event, DefaultEmitOptions, cancellationToken);
    }

    public async Task<EmitResult> Emit<TEvent>(
        StreamName stream,
        TEvent @event,
        EmitOptions options,
        CancellationToken cancellationToken = default
    )
        where TEvent : notnull
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        var streamName = ValidNameOf(stream);
        var now = time.GetUtcNow();

        var newEvent = new NewEvent(
            Guid.CreateVersion7(now),
            streamName,
            names.Events.NameOf(@event.GetType()),
            json.Serialize(@event),
            settings.Node,
            now,
            MetadataJson.Write(options.Metadata)
        );

        await UiThread.Leave();

        var position = await store.Append([newEvent], options.ExpectedVersion, options.Transaction, cancellationToken);

        signal.Notify();

        return new EmitResult(newEvent.EventId, position);
    }

    public Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, CancellationToken cancellationToken = default)
    {
        return EmitAll(stream, events, DefaultEmitOptions, cancellationToken);
    }

    public async Task<EmitResult> EmitAll(
        StreamName stream,
        IReadOnlyList<object> events,
        EmitOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(events);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        var streamName = ValidNameOf(stream);

        if (events.Count == 0)
        {
            throw new ArgumentException("EmitAll needs at least one event. To save one event, use Emit.", nameof(events));
        }

        var now = time.GetUtcNow();
        var metadata = MetadataJson.Write(options.Metadata);
        var newEvents = new List<NewEvent>(events.Count);

        for (var index = 0; index < events.Count; index++)
        {
            var @event = events[index] ?? throw new ArgumentException($"The event at position {index} is null.", nameof(events));

            newEvents.Add(new NewEvent(
                Guid.CreateVersion7(now),
                streamName,
                names.Events.NameOf(@event.GetType()),
                json.Serialize(@event),
                settings.Node,
                now,
                metadata
            ));
        }

        await UiThread.Leave();

        var position = await store.Append(newEvents, options.ExpectedVersion, options.Transaction, cancellationToken);

        signal.Notify();

        return new EmitResult(newEvents[^1].EventId, position);
    }

    public Task<Guid> Enqueue<TJob>(TJob job, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        return Enqueue(job, DefaultEnqueueOptions, cancellationToken);
    }

    public async Task<Guid> Enqueue<TJob>(TJob job, EnqueueOptions options, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        var now = time.GetUtcNow();
        var runAt = options.RunAt is { } requested && requested > now ? requested : now;

        var newJob = new NewJob(
            Guid.CreateVersion7(now),
            names.Jobs.NameOf(job.GetType()),
            json.Serialize(job),
            now,
            runAt,
            MetadataJson.Write(options.Metadata)
        );

        await UiThread.Leave();

        await store.AddJob(newJob, options.Transaction, cancellationToken);

        signal.Notify();

        return newJob.JobId;
    }

    private static string ValidNameOf(StreamName stream)
    {
        var name = stream.Value();

        if (string.IsNullOrWhiteSpace(name))
        {
            throw new ArgumentException("The stream name must not be empty.", nameof(stream));
        }

        if (name.Contains('\0'))
        {
            throw new ArgumentException("The stream name must not contain the character \\0.", nameof(stream));
        }

        if (name.Length > NameLimits.MaxStreamLength)
        {
            throw new ArgumentException(
                $"The stream name has {name.Length} characters. At most {NameLimits.MaxStreamLength} are allowed.",
                nameof(stream)
            );
        }

        return name;
    }
}
