using PulseSharp.Testing.InMemory;

namespace PulseSharp;

/// <summary>Adds a store in memory, for tests.</summary>
public static class PulseSharpInMemoryExtensions
{
    /// <summary>Keeps everything in memory, only for tests. All of it is lost when the app stops.</summary>
    public static PulseSharpBuilder UseInMemory(this PulseSharpBuilder pulse)
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.UseStore(new InMemoryStore());
    }
}
