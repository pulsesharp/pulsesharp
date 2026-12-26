using System.Text;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests
{
    [Fact]
    public async Task TheLongestNamesFit()
    {
        var stream = RandomLetters(NameLimits.MaxStreamLength);
        var handler = RandomLetters(NameLimits.MaxNameLength);
        var newEvent = Replicated(stream, "till-2") with { EventName = RandomLetters(NameLimits.MaxNameLength) };
        var lease = await Lease(handler, "worker-a");

        await Store.AppendReplicated([newEvent], None);
        await Store.SaveHandlerProgress(new HandlerProgress(handler, "worker-a", lease.Revision, 1, [new HandlerCursor(handler, stream, 1, CursorState.Failed, 1, null, null)]), None);

        Assert.Single(await Store.ReadStream(stream, 0, 10, None));
        Assert.Single(await Store.LoadCursors(handler, [stream], None));
    }

    [Fact]
    public async Task NumbersEventsPerStreamAndGlobally()
    {
        await Store.Initialize(None);

        var first = await Append("Sale-A", "SaleCompleted");
        var other = await Append("Sale-B", "SaleCompleted");
        var second = await Append("Sale-A", "SaleCompleted");

        Assert.Equal([1, 1, 2], [first.StreamPosition, other.StreamPosition, second.StreamPosition]);
        Assert.True(first.GlobalPosition < other.GlobalPosition && other.GlobalPosition < second.GlobalPosition);
    }

    [Fact]
    public async Task RefusesAnEventWhenTheExpectedVersionDoesNotMatch()
    {
        await Append("Sale-A", "SaleCompleted");

        var mismatch = await Assert.ThrowsAsync<ExpectedVersionMismatchException>(
            () => Append("Sale-A", "SaleCompleted", ExpectedVersion.NoStream)
        );

        Assert.Equal(1, mismatch.ActualPosition);
    }

    [Fact]
    public async Task SavesAnEventWhenTheExpectedVersionMatches()
    {
        await Append("Sale-A", "SaleCompleted");

        var next = await Append("Sale-A", "SaleCompleted", ExpectedVersion.Exactly(1));

        Assert.Equal(2, next.StreamPosition);
    }

    [Fact]
    public async Task ReadsTheEventsWithAName()
    {
        var first = await Append("Sale-A", "SaleCompleted");
        await Append("Sale-A", "SaleRefunded");
        var third = await Append("Sale-B", "SaleCompleted");

        var page = await Store.ReadAfter(new EventQuery(0, Names("SaleCompleted"), 100), None);

        Assert.Equal([first.EventId, third.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task ReadsAnEventAsItWasSaved()
    {
        await Append("Sale-A", "SaleCompleted", data: "{\"number\":7}");

        var page = await Store.ReadAfter(new EventQuery(0, Names("SaleCompleted"), 100), None);

        var stored = Assert.Single(page.Events);
        using var data = System.Text.Json.JsonDocument.Parse(stored.Data);
        Assert.Equal(7, data.RootElement.GetProperty("number").GetInt32());
        Assert.Equal(("Sale-A", "till-1", Now), (stored.Stream, stored.Origin, stored.EmittedAt));
    }

    [Fact]
    public async Task ReadsOnlyEventsAfterAPosition()
    {
        var first = await Append("Sale-A", "SaleCompleted");
        var second = await Append("Sale-B", "SaleCompleted");

        var page = await Store.ReadAfter(new EventQuery(first.GlobalPosition, Names("SaleCompleted"), 100), None);

        Assert.Equal([second.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task AReadOfAnEmptyStoreLooksNoFurtherThanItsStart()
    {
        var page = await Store.ReadAfter(new EventQuery(0, Names("SaleCompleted"), 10), None);

        Assert.Equal((0, false), (page.ReadTo, page.HasMore));
    }

    [Fact]
    public async Task AFullPageLooksAsFarAsItsLastEvent()
    {
        var first = await Append("Sale-A", "SaleCompleted");
        await Append("Sale-A", "SaleCompleted");

        var page = await Store.ReadAfter(new EventQuery(0, Names("SaleCompleted"), 1), None);

        Assert.Equal((first.GlobalPosition, true), (page.ReadTo, page.HasMore));
    }

    [Theory]
    [InlineData("SaleCompleted", 1)]
    [InlineData("Unknown", 0)]
    public async Task APageThatIsNotFullLooksAsFarAsTheNewestEvent(string eventName, int count)
    {
        await Append("Sale-A", "SaleCompleted");
        var newest = await Append("Sale-A", "SaleRefunded");

        var page = await Store.ReadAfter(new EventQuery(0, Names(eventName), 10), None);

        Assert.Equal(count, page.Events.Count);
        Assert.Equal((newest.GlobalPosition, false), (page.ReadTo, page.HasMore));
    }

    [Fact]
    public async Task AReadNeverGoesBack()
    {
        var newest = await Append("Sale-A", "SaleCompleted");

        var page = await Store.ReadAfter(new EventQuery(newest.GlobalPosition + 5, Names("SaleCompleted"), 10), None);

        Assert.Equal(newest.GlobalPosition + 5, page.ReadTo);
    }

    [Fact]
    public async Task AppendsSeveralEventsAtOnceInOrderAfterTheEventsAlreadyThere()
    {
        await Append("Sale-A", "SaleCompleted");
        var group = Group("Sale-A", 3);

        var saved = await Store.Append(group, ExpectedVersion.Exactly(1), null, None);

        var stream = await Store.ReadStream("Sale-A", 0, 10, None);
        Assert.Equal(4, saved);
        Assert.Equal(group.Select(newEvent => newEvent.EventId), stream.Skip(1).Select(stored => stored.EventId));
        Assert.Equal([1, 2, 3, 4], stream.Select(stored => stored.StreamPosition));
        Assert.Equal(stream.Select(stored => stored.GlobalPosition).Order(), stream.Select(stored => stored.GlobalPosition));
    }

    [Fact]
    public async Task SavesNoneOfTheEventsWhenTheExpectedVersionDoesNotMatch()
    {
        await Append("Sale-A", "SaleCompleted");

        var error = await Assert.ThrowsAsync<ExpectedVersionMismatchException>(() => Store.Append(Group("Sale-A", 3), ExpectedVersion.NoStream, null, None));

        Assert.Equal(1, error.ActualPosition);
        Assert.Single(await Store.ReadStream("Sale-A", 0, 10, None));
    }

    [Fact]
    public async Task AGroupOfEventsOnANewStreamStartsAtPositionOne()
    {
        var last = await Store.Append(Group("Menu", 2), ExpectedVersion.NoStream, null, None);

        var stream = await Store.ReadStream("Menu", 0, 10, None);
        Assert.Equal(2, last);
        Assert.Equal([1, 2], stream.Select(stored => stored.StreamPosition));
    }

    [Theory]
    [InlineData("Sale-A", 0, 10, new long[] { 1, 2, 3 })]
    [InlineData("Sale-A", 1, 10, new long[] { 2, 3 })]
    [InlineData("Sale-A", 0, 2, new long[] { 1, 2 })]
    [InlineData("Sale-Z", 0, 10, new long[0])]
    public async Task ReadsOneStreamInOrder(string stream, long afterPosition, int maxCount, long[] positions)
    {
        await Append("Sale-A", "SaleCompleted");
        await Append("Sale-B", "SaleCompleted");
        await Append("Sale-A", "SaleRefunded");
        await Append("Sale-A", "SaleCompleted");

        var events = await Store.ReadStream(stream, afterPosition, maxCount, None);

        Assert.Equal(positions, events.Select(stored => stored.StreamPosition));
        Assert.All(events, stored => Assert.Equal(stream, stored.Stream));
    }

    private static List<NewEvent> Group(string stream, int count)
    {
        return Enumerable
            .Range(1, count)
            .Select(number => new NewEvent(Guid.NewGuid(), stream, "SaleCompleted", Encoding.UTF8.GetBytes($$"""{"number":{{number}}}"""), "till-1", Now))
            .ToList();
    }

    private static string RandomLetters(int length)
    {
        return new string(Enumerable.Range(0, length).Select(_ => (char)Random.Shared.Next(0x4E00, 0x9FFF)).ToArray());
    }
}
