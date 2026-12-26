using PulseSharp.Names;

namespace PulseSharp.Testing;

/// <summary>An <see cref="IPulse"/> for tests that remembers what is emitted and enqueued, and runs nothing.</summary>
public class FakePulse : IPulse, IRecordedPulse
{
    private readonly Lock _lock = new();
    private readonly List<EmittedEvent> _events = [];
    private readonly List<EnqueuedJob> _jobs = [];
    private readonly Dictionary<string, long> _streamPositions = new(StringComparer.Ordinal);

    public IReadOnlyList<EmittedEvent> Events
    {
        get
        {
            lock (_lock)
            {
                return _events.ToList();
            }
        }
    }

    public IReadOnlyList<EnqueuedJob> Jobs
    {
        get
        {
            lock (_lock)
            {
                return _jobs.ToList();
            }
        }
    }

    /// <summary>When set, every <c>Emit</c> throws it.</summary>
    public Exception? ThrowOnEmit { get; set; }

    /// <summary>When set, every <c>Enqueue</c> throws it.</summary>
    public Exception? ThrowOnEnqueue { get; set; }

    public Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        return Emit(stream, @event, new EmitOptions(), cancellationToken);
    }

    public virtual Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, EmitOptions options, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        if (ThrowOnEmit is { } failure)
        {
            throw failure;
        }

        var streamName = stream.Value();

        lock (_lock)
        {
            _streamPositions.TryGetValue(streamName, out var current);

            if (!options.ExpectedVersion.Allows(current))
            {
                throw new ExpectedVersionMismatchException(streamName, options.ExpectedVersion, current);
            }

            _streamPositions[streamName] = current + 1;
            _events.Add(new EmittedEvent(@event, streamName, options));

            return Task.FromResult(new EmitResult(Guid.NewGuid(), current + 1));
        }
    }

    public Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, CancellationToken cancellationToken = default)
    {
        return EmitAll(stream, events, new EmitOptions(), cancellationToken);
    }

    public virtual Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, EmitOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(events);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        if (events.Count == 0)
        {
            throw new ArgumentException("EmitAll needs at least one event. To save one event, use Emit.", nameof(events));
        }

        if (events.Contains(null!))
        {
            throw new ArgumentException("An event in the list is null.", nameof(events));
        }

        if (ThrowOnEmit is { } failure)
        {
            throw failure;
        }

        var streamName = stream.Value();

        lock (_lock)
        {
            _streamPositions.TryGetValue(streamName, out var current);

            if (!options.ExpectedVersion.Allows(current))
            {
                throw new ExpectedVersionMismatchException(streamName, options.ExpectedVersion, current);
            }

            foreach (var @event in events)
            {
                _events.Add(new EmittedEvent(@event, streamName, options));
            }

            _streamPositions[streamName] = current + events.Count;

            return Task.FromResult(new EmitResult(Guid.NewGuid(), current + events.Count));
        }
    }

    public Task<Guid> Enqueue<TJob>(TJob job, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        return Enqueue(job, new EnqueueOptions(), cancellationToken);
    }

    public virtual Task<Guid> Enqueue<TJob>(TJob job, EnqueueOptions options, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(options);
        MetadataLimits.Require(options.Metadata, nameof(options));

        if (ThrowOnEnqueue is { } failure)
        {
            throw failure;
        }

        lock (_lock)
        {
            _jobs.Add(new EnqueuedJob(job, options.RunAt, options));
        }

        return Task.FromResult(Guid.NewGuid());
    }

    /// <summary>Forgets everything so far.</summary>
    public virtual void Clear()
    {
        lock (_lock)
        {
            _events.Clear();
            _jobs.Clear();
            _streamPositions.Clear();
        }
    }
}
