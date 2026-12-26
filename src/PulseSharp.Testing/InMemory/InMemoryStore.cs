using PulseSharp.Stores;

namespace PulseSharp.Testing.InMemory;

internal sealed partial class InMemoryStore : IPulseStore
{
    private readonly Lock _lock = new();

    public Task Initialize(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }
}
