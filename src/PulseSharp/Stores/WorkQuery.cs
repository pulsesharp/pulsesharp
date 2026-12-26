namespace PulseSharp.Stores;

internal sealed record WorkQuery(
    IReadOnlyCollection<string> HandlerNames,
    IReadOnlyCollection<string> JobNames,
    string WorkerId,
    DateTimeOffset Now,
    DateTimeOffset LeaseUntil
);
