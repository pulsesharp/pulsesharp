using System.Collections.ObjectModel;
using System.Reflection;

namespace PulseSharp.Testing;

/// <summary>Calls a handler directly in a test.</summary>
public static class HandlerTestExtensions
{
    /// <summary>Calls an event handler the way PulseSharp does.</summary>
    /// <param name="stream">The stream. The default is the name of the event.</param>
    /// <param name="attempt">1 for the first try, 2 for the first retry.</param>
    public static Task Handle<TEvent>(
        this IEventHandler<TEvent> handler,
        TEvent @event,
        string? stream = null,
        int attempt = 1,
        IReadOnlyDictionary<string, string>? metadata = null,
        CancellationToken cancellationToken = default
    )
        where TEvent : notnull
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);

        var type = @event.GetType();
        var eventName = type.GetCustomAttribute<EventNameAttribute>()?.Name ?? type.Name;

        var context = new EventContext
        {
            EventId = Guid.NewGuid(),
            EventName = eventName,
            Stream = stream ?? eventName,
            StreamPosition = 1,
            Origin = "test",
            EmittedAt = DateTimeOffset.UtcNow,
            Metadata = metadata ?? ReadOnlyDictionary<string, string>.Empty,
            HandlerName = handler.GetType().GetCustomAttribute<HandlerNameAttribute>()?.Name ?? handler.GetType().Name,
            Attempt = attempt
        };

        return handler.Handle(@event, context, cancellationToken);
    }

    /// <summary>Calls a job handler the way PulseSharp does, and returns the progress it reported.</summary>
    /// <param name="attempt">1 for the first try, 2 for the first retry.</param>
    public static async Task<FakeJobContext> Handle<TJob>(
        this IJobHandler<TJob> handler,
        TJob job,
        int attempt = 1,
        IReadOnlyDictionary<string, string>? metadata = null,
        CancellationToken cancellationToken = default
    )
        where TJob : notnull
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(job);

        var type = job.GetType();
        var context = new FakeJobContext(type.GetCustomAttribute<JobNameAttribute>()?.Name ?? type.Name, attempt, metadata);

        await handler.Handle(job, context, cancellationToken);

        return context;
    }
}
