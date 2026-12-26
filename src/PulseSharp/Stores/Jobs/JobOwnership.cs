namespace PulseSharp.Stores;

internal readonly record struct JobOwnership(bool Held, bool CancelRequested);
