using System.Text;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests
{
    [Fact]
    public async Task AppendsReplicatedEventsKeepingTheirIdentity()
    {
        await Append("Sale-A", "SaleCompleted");
        var fromTill = Replicated("Sale-A", "till-2");
        var other = Replicated("Product-1", "cloud");

        var saved = await Store.AppendReplicated([fromTill, other], None);

        var stored = await Store.ReadStream("Sale-A", 0, 10, None);
        var product = Assert.Single(await Store.ReadStream("Product-1", 0, 10, None));
        Assert.Equal(2, saved);
        Assert.Equal([1, 2], stored.Select(item => item.StreamPosition));
        Assert.Equal((fromTill.EventId, other.EventId), (stored[1].EventId, product.EventId));
        Assert.Equal(1, product.StreamPosition);
        Assert.True(stored[1].GlobalPosition < product.GlobalPosition);
        Assert.Equal("till-2", stored[1].Origin);
        Assert.Equal(Now.AddMinutes(-5), stored[1].EmittedAt);
        Assert.Contains("\"total\":", Encoding.UTF8.GetString(stored[1].Data), StringComparison.Ordinal);
    }

    [Fact]
    public async Task SkipsReplicatedEventsItAlreadyHas()
    {
        var first = Replicated("Sale-A", "till-2");
        var second = Replicated("Sale-A", "till-2");
        await Store.AppendReplicated([first], None);

        var saved = await Store.AppendReplicated([first, second, second], None);

        var stream = await Store.ReadStream("Sale-A", 0, 10, None);
        Assert.Equal(1, saved);
        Assert.Equal([(1, first.EventId), (2, second.EventId)], stream.Select(stored => (stored.StreamPosition, stored.EventId)));
    }

    [Fact]
    public async Task AnEmptyReplicatedBatchSavesNothing()
    {
        var saved = await Store.AppendReplicated([], None);

        Assert.Equal(0, saved);
    }

    [Fact]
    public async Task ReadsForSyncTheEventsOfAnOrigin()
    {
        var mine = await Append("Sale-A", "SaleCompleted");
        await Store.AppendReplicated([Replicated("Product-1", "cloud")], None);
        var later = await Append("Product-2", "ProductChanged");

        var page = await Store.ReadForSync(new SyncQuery(0, "till-1", null, [], 100), None);

        Assert.Equal([mine.EventId, later.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task ReadsForSyncTheEventsOfEveryOtherOriginThatStartWithAPrefix()
    {
        await Append("Store-7-Sale", "SaleCompleted");
        await Store.AppendReplicated([Replicated("Product-1", "cloud"), Replicated("Store-7-Price", "cloud")], None);

        var page = await Store.ReadForSync(new SyncQuery(0, null, "till-1", ["Store-7-"], 100), None);

        Assert.Equal(["Store-7-Price"], page.Events.Select(stored => stored.Stream));
    }

    [Fact]
    public async Task ReadsForSyncTheStreamsOfAnyPrefix()
    {
        await Append("Sale-A", "SaleCompleted");
        await Append("Product-1", "ProductChanged");
        await Append("Menu", "ProductAdded");

        var page = await Store.ReadForSync(new SyncQuery(0, null, null, ["Product-", "Menu"], 100), None);

        Assert.Equal(["Product-1", "Menu"], page.Events.Select(stored => stored.Stream));
    }

    [Fact]
    public async Task ReadsForSyncOnlyAfterAPosition()
    {
        var first = await Append("Sale-A", "SaleCompleted");
        var second = await Append("Sale-A", "SaleCompleted");

        var page = await Store.ReadForSync(new SyncQuery(first.GlobalPosition, null, null, [], 100), None);

        Assert.Equal([second.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task ASyncPositionStartsAtZero()
    {
        var position = await Store.LoadSyncPosition("cloud", SyncDirection.Push, None);

        Assert.Equal(0, position);
    }

    [Fact]
    public async Task KeepsTheLatestSyncPosition()
    {
        await Store.SaveSyncPosition("cloud", SyncDirection.Push, 5, None);

        await Store.SaveSyncPosition("cloud", SyncDirection.Push, 9, None);

        Assert.Equal(9, await Store.LoadSyncPosition("cloud", SyncDirection.Push, None));
    }

    [Theory]
    [InlineData("cloud", nameof(SyncDirection.Pull))]
    [InlineData("other", nameof(SyncDirection.Push))]
    public async Task ASyncPositionBelongsToOneRemoteAndDirection(string remote, string direction)
    {
        await Store.SaveSyncPosition("cloud", SyncDirection.Push, 5, None);

        var position = await Store.LoadSyncPosition(remote, Enum.Parse<SyncDirection>(direction), None);

        Assert.Equal(0, position);
    }

    [Theory]
    [InlineData(0, "till-1", 3, 3, true)]
    [InlineData(3, "till-1", 1, 4, false)]
    [InlineData(0, "till-2", 0, 4, false)]
    public async Task SaysWhetherThereIsMoreToSync(long afterPosition, string origin, int count, long readTo, bool hasMore)
    {
        for (var number = 0; number < 4; number++)
        {
            await Append($"Sale-{number}", "SaleCompleted");
        }

        var page = await Store.ReadForSync(new SyncQuery(afterPosition, origin, null, [], 3), None);

        Assert.Equal((count, readTo, hasMore), (page.Events.Count, page.ReadTo, page.HasMore));
    }

    [Theory]
    [InlineData(0, null, null, new string[0], 100, 5)]
    [InlineData(0, "till-1", null, new string[0], 100, 3)]
    [InlineData(0, null, "till-1", new string[0], 100, 2)]
    [InlineData(0, null, null, new[] { "Sale-till-1-" }, 100, 2)]
    [InlineData(0, null, null, new[] { "Sale-till-1-", "Menu" }, 100, 3)]
    [InlineData(1, "till-1", null, new string[0], 100, 2)]
    [InlineData(0, null, null, new string[0], 3, 3)]
    [InlineData(100, null, null, new string[0], 100, 0)]
    public async Task CountsTheEventsForSync(long afterPosition, string? origin, string? exceptOrigin, string[] prefixes, int maxCount, int expected)
    {
        await Append("Sale-till-1-a", "SaleCompleted");
        await Store.AppendReplicated([Replicated("Sale-till-2-a", "till-2"), Replicated("Product-1", "cloud")], None);
        await Append("Sale-till-1-b", "SaleCompleted");
        await Append("Menu", "ProductAdded");

        var count = await Store.CountForSync(new SyncQuery(afterPosition, origin, exceptOrigin, prefixes, maxCount), None);

        Assert.Equal(expected, count);
    }

    private static NewEvent Replicated(string stream, string origin)
    {
        return new NewEvent(Guid.NewGuid(), stream, "Replicated", "{\"total\":5}"u8.ToArray(), origin, Now.AddMinutes(-5));
    }
}
