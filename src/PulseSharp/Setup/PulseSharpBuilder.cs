using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PulseSharp.Handlers;
using PulseSharp.Helpers;
using PulseSharp.Jobs;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace PulseSharp;

/// <summary>Sets up PulseSharp: the store, the handlers and the settings.</summary>
public sealed class PulseSharpBuilder
{
    private readonly Dictionary<string, RegisteredHandler> _handlers = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RegisteredJob> _jobs = new(StringComparer.Ordinal);
    private IPulseStore? _store;

    internal PulseSharpBuilder(IServiceCollection services)
    {
        Services = services;
    }

    /// <summary>The services of the app.</summary>
    public IServiceCollection Services { get; }

    /// <summary>The name of this app instance, for example <c>till-1</c>. The default is the machine name.</summary>
    public string Node { get; set; } = Environment.MachineName.ToLowerInvariant();

    /// <summary>How many times to try an event before its stream stops. The default is 5.</summary>
    public int MaxAttempts { get; set; } = 5;

    /// <summary>The wait before the first retry. It doubles each time, up to 5 minutes. The default is 1 second.</summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Settings that most apps never change.</summary>
    public PulseSharpOptions Advanced { get; } = new();

    internal Json Json { get; } = new();

    internal TypeNames EventNames { get; } = TypeNames.ForEvents();

    internal TypeNames JobNames { get; } = TypeNames.ForJobs();

    /// <summary>Adds a handler as a function.</summary>
    /// <param name="name">Progress is saved under this name, so never change it.</param>
    public PulseSharpBuilder On<TEvent>(string name, Func<TEvent, EventContext, CancellationToken, Task> handler)
        where TEvent : notnull
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(handler);

        AddEventHandler(
            name,
            handler,
            typeof(TEvent),
            (_, data, context, cancellationToken) => handler(Json.Deserialize<TEvent>(data), context, cancellationToken)
        );

        return this;
    }

    /// <summary>Adds a handler class. Each event gets a new instance.</summary>
    public PulseSharpBuilder AddHandler<TEvent, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>()
        where TEvent : notnull
        where THandler : class, IEventHandler<TEvent>
    {
        Services.TryAddTransient<THandler>();

        AddEventHandler(
            HandlerNames.NameOf(typeof(THandler)),
            typeof(THandler),
            typeof(TEvent),
            (services, data, context, cancellationToken) =>
                InvokeHandlerClass<TEvent, THandler>(services, Json.Deserialize<TEvent>(data), context, cancellationToken)
        );

        return this;
    }

    /// <summary>Adds a job handler as a function.</summary>
    public PulseSharpBuilder OnJob<TJob>(Func<TJob, JobContext, CancellationToken, Task> handler)
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(handler);

        AddJob(
            typeof(TJob),
            handler,
            (_, data, context, cancellationToken) => handler(Json.Deserialize<TJob>(data), context, cancellationToken)
        );

        return this;
    }

    /// <summary>Adds a job handler class. Each job gets a new instance.</summary>
    public PulseSharpBuilder AddJobHandler<TJob, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>()
        where TJob : notnull
        where THandler : class, IJobHandler<TJob>
    {
        Services.TryAddTransient<THandler>();

        AddJob(
            typeof(TJob),
            typeof(THandler),
            (services, data, context, cancellationToken) =>
                InvokeJobHandlerClass<TJob, THandler>(services, Json.Deserialize<TJob>(data), context, cancellationToken)
        );

        return this;
    }

    internal Settings BuildSettings()
    {
        if (string.IsNullOrWhiteSpace(Node))
        {
            throw new InvalidOperationException("PulseSharp: Node must not be empty.");
        }

        if (MaxAttempts < 1)
        {
            throw new InvalidOperationException("PulseSharp: MaxAttempts must be at least 1.");
        }

        if (RetryDelay <= TimeSpan.Zero || Advanced.PollInterval <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("PulseSharp: RetryDelay and Advanced.PollInterval must be greater than zero.");
        }

        if (Advanced.MaxParallelStreams < 1 || Advanced.MaxParallelJobs < 1)
        {
            throw new InvalidOperationException("PulseSharp: Advanced.MaxParallelStreams and Advanced.MaxParallelJobs must be at least 1.");
        }

        if (Advanced.JsonOptions is not null)
        {
            Json.Use(Advanced.JsonOptions);
        }

        if (Advanced.KeepFinishedJobs <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("PulseSharp: Advanced.KeepFinishedJobs must be greater than zero, or null to keep every job.");
        }

        if (Advanced.HandlerTimeout <= TimeSpan.Zero || Advanced.JobTimeout <= TimeSpan.Zero)
        {
            throw new InvalidOperationException(
                "PulseSharp: Advanced.HandlerTimeout and Advanced.JobTimeout must be greater than zero, or null for no limit."
            );
        }

        return new Settings(
            Node,
            MaxAttempts,
            RetryDelay,
            Advanced.PollInterval,
            Advanced.MaxParallelStreams,
            Advanced.MaxParallelJobs,
            Settings.LeaseFor(Advanced.PollInterval, missedRenewals: 30),
            Settings.LeaseFor(Advanced.PollInterval, missedRenewals: 10),
            Advanced.KeepFinishedJobs,
            Advanced.HandlerTimeout,
            Advanced.JobTimeout,
            _handlers.Values.ToList(),
            new Dictionary<string, RegisteredJob>(_jobs, StringComparer.Ordinal)
        );
    }

    internal PulseSharpBuilder UseStore(IPulseStore store)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;

        return this;
    }

    internal IPulseStore ChosenStore()
    {
        return _store
            ?? throw new InvalidOperationException("PulseSharp needs a store. Choose one: pulse.UseSqlite(\"app.db\") or pulse.UsePostgreSql(connectionString).");
    }

    private void AddJob(Type jobType, object source, JobInvoker invoker)
    {
        var jobName = JobNames.NameOf(jobType);

        if (_jobs.TryGetValue(jobName, out var existing))
        {
            if (Equals(existing.Source, source))
            {
                return;
            }

            throw new InvalidOperationException(
                $"The job '{jobName}' already has a handler. A job type has exactly one handler."
            );
        }

        _jobs.Add(jobName, new RegisteredJob(source, invoker));
    }

    private static async Task InvokeJobHandlerClass<TJob, THandler>(
        IServiceProvider services,
        TJob job,
        JobContext context,
        CancellationToken cancellationToken
    )
        where TJob : notnull
        where THandler : class, IJobHandler<TJob>
    {
        await using var scope = services.CreateAsyncScope();
        var handler = scope.ServiceProvider.GetRequiredService<THandler>();

        await handler.Handle(job, context, cancellationToken);
    }

    private void AddEventHandler(string name, object source, Type eventType, EventInvoker invoker)
    {
        var eventName = EventNames.NameOf(eventType);

        if (name.Length > NameLimits.MaxNameLength)
        {
            throw new InvalidOperationException($"The handler name '{name}' has {name.Length} characters. At most {NameLimits.MaxNameLength} are allowed.");
        }

        if (!_handlers.TryGetValue(name, out var handler))
        {
            handler = new RegisteredHandler(name, source);
            _handlers.Add(name, handler);
        }
        else if (!Equals(handler.Source, source))
        {
            throw new InvalidOperationException(
                $"The handler name '{name}' is used twice. Handler names must be unique: " +
                "set one with [HandlerName(\"...\")] or with the name argument of On."
            );
        }

        handler.Add(eventName, invoker);
    }

    private static async Task InvokeHandlerClass<TEvent, THandler>(
        IServiceProvider services,
        TEvent @event,
        EventContext context,
        CancellationToken cancellationToken
    )
        where TEvent : notnull
        where THandler : class, IEventHandler<TEvent>
    {
        await using var scope = services.CreateAsyncScope();
        var handler = scope.ServiceProvider.GetRequiredService<THandler>();

        await handler.Handle(@event, context, cancellationToken);
    }
}
