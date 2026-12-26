using System.Text;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests : IDisposable
{
    private static readonly DateTimeOffset Now = new(2026, 10, 11, 12, 0, 0, 123, TimeSpan.Zero);
    private static readonly CancellationToken None = CancellationToken.None;

    private protected abstract IPulseStore Store { get; }

    public virtual void Dispose()
    {
        GC.SuppressFinalize(this);
    }

    private async Task<StoredEvent> Append(string stream, string eventName, ExpectedVersion expected = default, string data = "{}")
    {
        var newEvent = new NewEvent(Guid.NewGuid(), stream, eventName, Encoding.UTF8.GetBytes(data), "till-1", Now);
        var position = await Store.Append([newEvent], expected, null, None);

        return Assert.Single(await Store.ReadStream(stream, position - 1, 1, None));
    }
}
