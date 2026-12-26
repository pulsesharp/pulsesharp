namespace PulseSharp.Stores;

internal sealed record EventQuery(
    long AfterPosition,
    IReadOnlySet<string> EventNames,
    int MaxCount
);
