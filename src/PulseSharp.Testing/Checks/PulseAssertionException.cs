namespace PulseSharp.Testing;

/// <summary>A check in a test failed.</summary>
public sealed class PulseAssertionException(string message) : Exception(message);
