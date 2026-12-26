namespace PulseSharp.Stores;

internal readonly record struct HandlerOwnership(bool Held, long Revision, long Position);
