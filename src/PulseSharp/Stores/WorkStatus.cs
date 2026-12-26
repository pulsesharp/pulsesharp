namespace PulseSharp.Stores;

internal readonly record struct WorkStatus(
    long NewestEvent,
    long ControlChanges,
    long? FirstDueJob,
    bool HasEventsToMove,
    bool HasFreeHandler
);
