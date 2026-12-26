using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class EventPageTests
{
    [Theory]
    [InlineData(0, 0, 0, false)]
    [InlineData(10, 100, 100, false)]
    [InlineData(100, 50, 100, false)]
    [InlineData(10, 500_010, 500_010, false)]
    [InlineData(10, 500_011, 500_010, true)]
    public void APageWithoutEventsReadsOnWhereTheStoreStoppedLooking(long after, long newest, long readTo, bool hasMore)
    {
        Assert.Equal(new EventPage([], readTo, hasMore), EventPage.From([], after, 10, newest));
    }

    [Theory]
    [InlineData(2, 7, 7, true)]
    [InlineData(3, 9, 9, false)]
    [InlineData(3, 5, 7, false)]
    public void APageReadsOnAfterItsLastEventOrTheNewestOne(int maxCount, long newest, long readTo, bool hasMore)
    {
        var page = EventPage.From([Event(3), Event(7)], 0, maxCount, newest);

        Assert.Equal((readTo, hasMore), (page.ReadTo, page.HasMore));
    }

    private static StoredEvent Event(long position)
    {
        return new StoredEvent(position, Guid.NewGuid(), "Sale-1", position, "SaleCompleted", [], "till-1", DateTimeOffset.UnixEpoch);
    }
}
