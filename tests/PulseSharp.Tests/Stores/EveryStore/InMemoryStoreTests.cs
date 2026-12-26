using PulseSharp.Stores;
using PulseSharp.Testing.InMemory;

namespace PulseSharp.Tests;

public sealed class InMemoryStoreTests : StoreTests
{
    private protected override IPulseStore Store { get; } = new InMemoryStore();
}
