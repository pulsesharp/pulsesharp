using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PulseSharp.Helpers;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace PulseSharp.Testing;

/// <summary>Runs the real PulseSharp in a test, in memory, with fast retries.</summary>
public sealed class PulseTestHost : IPulse, IRecordedPulse, IAsyncDisposable
{
    private const int PageSize = 1000;
    private const int MaxJobs = 100_000;
    private static readonly TimeSpan DefaultIdleTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan CheckEvery = TimeSpan.FromMilliseconds(10);

    private readonly ServiceProvider _services;
    private readonly IReadOnlyList<IHostedService> _hostedServices;
    private readonly IPulse _pulse;
    private readonly IPulseStore _store;
    private readonly Settings _settings;
    private readonly EventJobNames _names;
    private readonly Json _json;
    private readonly TimeProvider _time;
    private long _eventsBefore;
    private HashSet<Guid> _jobsBefore = [];

    private PulseTestHost(ServiceProvider services, IReadOnlyList<IHostedService> hostedServices, IPulseStore store)
    {
        _services = services;
        _hostedServices = hostedServices;
        _store = store;
        _pulse = services.GetRequiredService<IPulse>();
        _settings = services.GetRequiredService<Settings>();
        _names = services.GetRequiredService<EventJobNames>();
        _json = services.GetRequiredService<Json>();
        _time = services.GetRequiredService<TimeProvider>();
    }

    /// <summary>The services of the app, for example to get a fake.</summary>
    public IServiceProvider Services => _services;

    /// <summary>Retry, skip, rewind and jobs.</summary>
    public IPulseControl Control => _services.GetRequiredService<IPulseControl>();

    /// <summary>The events since the start or the last <c>Given</c>. Call <see cref="WaitUntilIdle"/> first.</summary>
    public IReadOnlyList<EmittedEvent> Events => RunNow(() => ReadAllEvents(_eventsBefore))
        .Select(storedEvent => new EmittedEvent(
            ToObject(_names.Events, storedEvent.EventName, storedEvent.Data),
            storedEvent.Stream,
            new EmitOptions { Metadata = MetadataJson.Read(storedEvent.Metadata) }
        ))
        .ToList();

    /// <summary>The jobs since the start or the last <c>Given</c>. Call <see cref="WaitUntilIdle"/> first.</summary>
    public IReadOnlyList<EnqueuedJob> Jobs => RunNow(ReadAllJobs)
        .Where(job => !_jobsBefore.Contains(job.JobId))
        .Select(job => new EnqueuedJob(
            ToObject(_names.Jobs, job.JobName, job.Data),
            job.RunAt > job.EnqueuedAt ? job.RunAt : null,
            new EnqueueOptions { Metadata = MetadataJson.Read(job.Metadata) }
        ))
        .ToList();

    /// <summary>Starts PulseSharp with your handlers and services.</summary>
    public static async Task<PulseTestHost> Start(Action<PulseSharpBuilder> configure, Action<IServiceCollection>? services = null)
    {
        ArgumentNullException.ThrowIfNull(configure);
        CheckVersions();

        var collection = new ServiceCollection();

        services?.Invoke(collection);

        collection.AddPulseSharp(pulse =>
        {
            pulse.UseInMemory();
            pulse.Node = "test";
            pulse.RetryDelay = TimeSpan.FromMilliseconds(10);
            pulse.Advanced.PollInterval = TimeSpan.FromMilliseconds(20);
            configure(pulse);
        });

        await UiThread.Leave();

        var provider = collection.BuildServiceProvider();

        var hostedServices = provider.GetServices<IHostedService>().ToList();

        foreach (var hostedService in hostedServices)
        {
            await hostedService.StartAsync(CancellationToken.None);
        }

        return new PulseTestHost(provider, hostedServices, provider.GetRequiredService<IPulseStore>());
    }

    /// <summary>Saves events that happened before the test, and waits until they are handled.</summary>
    public Task Given(StreamName stream, params object[] events)
    {
        ArgumentNullException.ThrowIfNull(stream);

        return GivenEvents(stream, events);
    }

    /// <summary>Saves events that happened before the test, each to the stream named after its type.</summary>
    public Task Given(params object[] events)
    {
        return GivenEvents(null, events);
    }

    /// <summary>Waits until all work is done, for at most 10 seconds unless you say otherwise.</summary>
    public async Task WaitUntilIdle(TimeSpan? timeout = null)
    {
        await UiThread.Leave();

        var limit = timeout ?? DefaultIdleTimeout;
        var deadline = DateTimeOffset.UtcNow + limit;
        Snapshot? previous = null;

        while (true)
        {
            var snapshot = await TakeSnapshot();

            if (snapshot.Busy is null && previous is { Busy: null } && previous.Fingerprint == snapshot.Fingerprint)
            {
                return;
            }

            if (DateTimeOffset.UtcNow > deadline)
            {
                throw new PulseAssertionException(
                    $"PulseSharp was still busy after {limit.TotalSeconds:0.###} seconds. {snapshot.Busy ?? "Its work kept changing."}"
                );
            }

            previous = snapshot;

            await Task.Delay(CheckEvery);
        }
    }

    /// <summary>Checks that no handler and no job failed.</summary>
    public void NothingFailed()
    {
        var failures = RunNow(ReadFailures);

        if (failures.Count > 0)
        {
            throw new PulseAssertionException($"Expected no failures, but found {failures.Count}:{Environment.NewLine}{string.Join(Environment.NewLine, failures)}");
        }
    }

    public Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        return _pulse.Emit(stream, @event, cancellationToken);
    }

    public Task<EmitResult> Emit<TEvent>(StreamName stream, TEvent @event, EmitOptions options, CancellationToken cancellationToken = default)
        where TEvent : notnull
    {
        return _pulse.Emit(stream, @event, options, cancellationToken);
    }

    public Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, CancellationToken cancellationToken = default)
    {
        return _pulse.EmitAll(stream, events, cancellationToken);
    }

    public Task<EmitResult> EmitAll(StreamName stream, IReadOnlyList<object> events, EmitOptions options, CancellationToken cancellationToken = default)
    {
        return _pulse.EmitAll(stream, events, options, cancellationToken);
    }

    public Task<Guid> Enqueue<TJob>(TJob job, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        return _pulse.Enqueue(job, cancellationToken);
    }

    public Task<Guid> Enqueue<TJob>(TJob job, EnqueueOptions options, CancellationToken cancellationToken = default)
        where TJob : notnull
    {
        return _pulse.Enqueue(job, options, cancellationToken);
    }

    /// <summary>Stops PulseSharp.</summary>
    public async ValueTask DisposeAsync()
    {
        await UiThread.Leave();

        foreach (var hostedService in _hostedServices.Reverse())
        {
            await hostedService.StopAsync(CancellationToken.None);
        }

        await _services.DisposeAsync();
    }

    private async Task GivenEvents(StreamName? stream, object[] events)
    {
        ArgumentNullException.ThrowIfNull(events);

        await UiThread.Leave();

        foreach (var @event in events)
        {
            ArgumentNullException.ThrowIfNull(@event, nameof(events));

            var target = stream ?? StreamName.From(_names.Events.NameOf(@event.GetType()));

            await _pulse.Emit(target, @event);
        }

        await WaitUntilIdle();

        var all = await ReadAllEvents(0);

        _eventsBefore = all.Count > 0 ? all[^1].GlobalPosition : 0;
        _jobsBefore = (await ReadAllJobs()).Select(job => job.JobId).ToHashSet();
    }

    private async Task<Snapshot> TakeSnapshot()
    {
        var jobs = await ReadAllJobs();
        var cursors = new List<HandlerCursor>();

        foreach (var handler in _settings.Handlers)
        {
            cursors.AddRange(await ReadCursors(handler.Name, null));
        }

        var events = await ReadAllEvents(0);

        var busy = jobs.Select(DescribeIfBusy).FirstOrDefault(description => description is not null)
            ?? DescribeUnhandledEvent(events, cursors);

        return new Snapshot(busy, TakeFingerprint(jobs, cursors, events));
    }

    private string? DescribeIfBusy(StoredJob job)
    {
        if (!_settings.Jobs.ContainsKey(job.JobName))
        {
            return null;
        }

        return job.State switch
        {
            JobState.Running => $"Job {job.JobName} {job.JobId} is still running.",
            JobState.Retrying => $"Job {job.JobName} {job.JobId} is waiting for a retry.",
            JobState.Pending when job.RunAt <= _time.GetUtcNow() => $"Job {job.JobName} {job.JobId} is waiting to run.",
            _ => null
        };
    }

    private string? DescribeUnhandledEvent(IReadOnlyList<StoredEvent> events, IReadOnlyList<HandlerCursor> cursors)
    {
        var cursorOf = cursors.ToDictionary(cursor => (cursor.HandlerName, cursor.Stream));

        foreach (var storedEvent in events)
        {
            foreach (var handler in _settings.Handlers.Where(handler => handler.Handles(storedEvent.EventName)))
            {
                if (IsWaiting(storedEvent, cursorOf.GetValueOrDefault((handler.Name, storedEvent.Stream))))
                {
                    return $"Handler '{handler.Name}' has not handled event {storedEvent.StreamPosition} ({storedEvent.EventName}) of stream {storedEvent.Stream} yet.";
                }
            }
        }

        return null;
    }

    private static bool IsWaiting(StoredEvent storedEvent, HandlerCursor? cursor)
    {
        return cursor is null
            || cursor.State is CursorState.Retrying or CursorState.CatchingUp
            || (cursor.State == CursorState.Active && cursor.Position < storedEvent.StreamPosition);
    }

    private static string TakeFingerprint(IReadOnlyList<StoredJob> jobs, IReadOnlyList<HandlerCursor> cursors, IReadOnlyList<StoredEvent> events)
    {
        var jobStates = jobs.Select(job => $"{job.JobId}:{job.State}");
        var cursorStates = cursors.Select(cursor => $"{cursor.HandlerName}/{cursor.Stream}:{cursor.Position}:{cursor.State}");

        return string.Join(';', [.. jobStates, .. cursorStates, $"events:{events.Count}"]);
    }

    private async Task<List<StoredEvent>> ReadAllEvents(long afterPosition)
    {
        var events = new List<StoredEvent>();

        while (true)
        {
            var page = await _store.ReadForSync(new SyncQuery(afterPosition, null, null, [], PageSize), CancellationToken.None);

            events.AddRange(page.Events);

            if (!page.HasMore)
            {
                return events;
            }

            afterPosition = page.ReadTo;
        }
    }

    private async Task<List<HandlerCursor>> ReadCursors(string handlerName, CursorState? state)
    {
        var cursors = new List<HandlerCursor>();

        while (true)
        {
            var afterStream = cursors.Count > 0 ? cursors[^1].Stream : null;
            var page = await _store.FindCursors(new CursorQuery(handlerName, state, afterStream, PageSize), CancellationToken.None);

            cursors.AddRange(page);

            if (page.Count < PageSize)
            {
                return cursors;
            }
        }
    }

    private async Task<List<StoredJob>> ReadAllJobs()
    {
        var newestFirst = await _store.GetJobs(null, MaxJobs, CancellationToken.None);

        return newestFirst.Reverse().ToList();
    }

    private async Task<List<string>> ReadFailures()
    {
        var failures = new List<string>();

        foreach (var handler in _settings.Handlers)
        {
            var cursors = await ReadCursors(handler.Name, CursorState.Failed);

            failures.AddRange(cursors
                .Select(cursor => $"  Handler '{cursor.HandlerName}' stopped on stream {cursor.Stream}: {FirstLine(cursor.LastError)}"));
        }

        var jobs = await _store.GetJobs(JobState.Failed, MaxJobs, CancellationToken.None);

        failures.AddRange(jobs.Select(job => $"  Job {job.JobName} {job.JobId} failed: {FirstLine(job.LastError)}"));

        return failures;
    }

    private object ToObject(TypeNames names, string name, byte[] data)
    {
        if (names.TypeOf(name) is { } type)
        {
            return _json.Deserialize(data, type);
        }

        using var document = System.Text.Json.JsonDocument.Parse(data);

        return document.RootElement.Clone();
    }

    private static string FirstLine(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return "no error message";
        }

        var end = text.IndexOfAny(['\r', '\n']);

        return end < 0 ? text : text[..end];
    }

    private static T RunNow<T>(Func<Task<T>> read)
    {
        return Task.Run(read).GetAwaiter().GetResult();
    }

    private static void CheckVersions()
    {
        var engine = typeof(PulseSharpBuilder).Assembly.GetName().Version;
        var testing = typeof(PulseTestHost).Assembly.GetName().Version;

        if (engine != testing)
        {
            throw new InvalidOperationException(
                $"PulseSharp.Testing {testing} needs PulseSharp {testing}, but PulseSharp {engine} is loaded. Use the same version of both packages."
            );
        }
    }

    private sealed record Snapshot(string? Busy, string Fingerprint);
}
