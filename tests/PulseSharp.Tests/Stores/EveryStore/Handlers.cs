using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests
{
    [Fact]
    public async Task SavesCursorsAndPositionTogether()
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(lease, 10, Cursor("Sale-A", 1), Cursor("Sale-B", 5));
        var retrying = Cursor("Sale-A", 2, CursorState.Retrying) with { Attempts = 1, LastError = "boom", RetryAt = Now };

        var saved = await Save(lease, 20, retrying);

        Assert.True(saved);
        Assert.Equal([retrying, Cursor("Sale-B", 5)], await AllCursors());
        Assert.Equal(20, (await Lease("receipts", "worker-a")).Position);
    }

    [Fact]
    public async Task SavesAPositionWithoutCursors()
    {
        var lease = await Lease("receipts", "worker-a");

        var saved = await Save(lease, 25);

        Assert.True(saved);
        Assert.Equal(25, (await Lease("receipts", "worker-a")).Position);
    }

    [Fact]
    public async Task ProgressBelongsToOneHandler()
    {
        var lease = await Lease("receipts", "worker-a");
        await Lease("other", "worker-a");

        await Save(lease, 10, Cursor("Sale-A", 1));

        Assert.Equal(0, (await Lease("other", "worker-a")).Position);
        Assert.Empty(await Store.LoadCursors("other", ["Sale-A"], None));
    }

    [Fact]
    public async Task LoadsOnlyTheCursorsOfTheGivenStreams()
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(lease, 10, Cursor("Sale-A", 1), Cursor("Sale-B", 5));

        var cursors = await Store.LoadCursors("receipts", ["Sale-A", "Sale-Z"], None);

        Assert.Equal([Cursor("Sale-A", 1)], cursors);
    }

    [Fact]
    public async Task LoadsNoCursorsForNoStreams()
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(lease, 10, Cursor("Sale-A", 1));

        var cursors = await Store.LoadCursors("receipts", [], None);

        Assert.Empty(cursors);
    }

    [Fact]
    public async Task AChangedCursorGivesTheHandlerANewRevision()
    {
        var old = await Lease("receipts", "worker-a");

        await Store.ChangeCursor(Cursor("Sale-A", 7), None);

        Assert.Equal(old.Revision + 1, (await Lease("receipts", "worker-a")).Revision);
        Assert.Equal([Cursor("Sale-A", 7)], await AllCursors());
    }

    [Fact]
    public async Task ARunnerSeesThatSomebodyElseHadTheHandlerInBetween()
    {
        var before = await Lease("receipts", "worker-a");
        await Store.ReleaseHandler("receipts", "worker-a", None);
        await Lease("receipts", "worker-b");
        await Store.ReleaseHandler("receipts", "worker-b", None);

        var after = await Lease("receipts", "worker-a");

        Assert.True(after.Held);
        Assert.NotEqual(before.Revision, after.Revision);
    }

    [Fact]
    public async Task RejectsProgressFromAnOldRevision()
    {
        var old = await Lease("receipts", "worker-a");
        await Store.ChangeCursor(Cursor("Sale-A", 7), None);

        var saved = await Save(old, 30, Cursor("Sale-A", 9), Cursor("Sale-B", 1));

        Assert.False(saved);
        Assert.Equal([Cursor("Sale-A", 7)], await AllCursors());
        Assert.Equal(0, (await Lease("receipts", "worker-a")).Position);
    }

    [Fact]
    public async Task AcceptsProgressFromTheNewRevision()
    {
        await Lease("receipts", "worker-a");
        await Store.ChangeCursor(Cursor("Sale-A", 7), None);
        var current = await Lease("receipts", "worker-a");

        var saved = await Save(current, 30, Cursor("Sale-A", 3));

        Assert.True(saved);
        Assert.Equal([Cursor("Sale-A", 3)], await AllCursors());
    }

    [Fact]
    public async Task RejectsProgressOfAnUnknownHandler()
    {
        var saved = await Store.SaveHandlerProgress(new HandlerProgress("unknown", "worker-a", 0, 1, [Cursor("Sale-A", 1)]), None);

        Assert.False(saved);
    }

    [Fact]
    public async Task AWorkerThatTakesOverStartsAtTheSavedPosition()
    {
        var lost = await Lease("receipts", "worker-a");
        await Save(lost, 5, Cursor("Sale-A", 1));

        var taken = await Store.LeaseHandler("receipts", "worker-b", Now.AddMinutes(2), TimeSpan.FromMinutes(1), None);

        Assert.Equal(new HandlerOwnership(true, lost.Revision + 1, 5), taken);
    }

    [Fact]
    public async Task RejectsProgressFromAWorkerThatLostTheHandler()
    {
        var lost = await Lease("receipts", "worker-a");
        await Save(lost, 5, Cursor("Sale-A", 1));
        await Store.LeaseHandler("receipts", "worker-b", Now.AddMinutes(2), TimeSpan.FromMinutes(1), None);

        var saved = await Save(lost, 9, Cursor("Sale-A", 2));

        Assert.False(saved);
        Assert.Equal([Cursor("Sale-A", 1)], await AllCursors());
    }

    [Fact]
    public async Task ARunnerThatKeepsAskingNeverLosesTheHandler()
    {
        for (var second = 0; second < 40; second++)
        {
            var now = Now.AddSeconds(second);
            Assert.True((await Store.LeaseHandler("receipts", "worker-a", now, TimeSpan.FromSeconds(10), None)).Held);
            Assert.False((await Store.LeaseHandler("receipts", "worker-b", now.AddSeconds(5), TimeSpan.FromSeconds(10), None)).Held);
        }
    }

    [Theory]
    [InlineData("receipts", CursorState.Failed, null, new[] { "Sale-2", "Sale-3" })]
    [InlineData("receipts", CursorState.Failed, "Sale-3", new[] { "Sale-5" })]
    [InlineData("receipts", CursorState.Active, null, new[] { "Sale-1" })]
    [InlineData("receipts", null, "Sale-3", new[] { "Sale-4", "Sale-5" })]
    [InlineData("other", null, null, new string[0])]
    public async Task FindsCursorsByStateOnePageAtATime(string handlerName, CursorState? state, string? afterStream, string[] streams)
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(
            lease,
            1,
            Cursor("Sale-1", 1),
            Cursor("Sale-2", 1, CursorState.Failed),
            Cursor("Sale-3", 1, CursorState.Failed),
            Cursor("Sale-4", 1, CursorState.CatchingUp),
            Cursor("Sale-5", 1, CursorState.Failed)
        );

        var cursors = await Store.FindCursors(new CursorQuery(handlerName, state, afterStream, 2), None);

        Assert.Equal(streams, cursors.Select(cursor => cursor.Stream));
    }

    [Fact]
    public async Task RetriesOnlyTheFailedCursorsOfOneHandler()
    {
        var lease = await Lease("receipts", "worker-a");
        var other = await Lease("other", "worker-a");
        var failed = Cursor("Sale-A", 4, CursorState.Failed) with { Attempts = 5, LastError = "boom" };
        var retrying = Cursor("Sale-B", 2, CursorState.Retrying) with { Attempts = 1, LastError = "later", RetryAt = Now };
        await Save(lease, 8, failed, retrying);
        await Store.SaveHandlerProgress(new HandlerProgress("other", "worker-a", other.Revision, 8, [failed with { HandlerName = "other" }]), None);

        var retried = await Store.RetryFailedCursors("receipts", None);

        Assert.Equal(1, retried);
        Assert.Equal([Cursor("Sale-A", 4, CursorState.CatchingUp), retrying], await AllCursors());
        Assert.Equal(new HandlerOwnership(true, lease.Revision + 1, 8), await Lease("receipts", "worker-a"));
        Assert.Equal(CursorState.Failed, Assert.Single(await Store.LoadCursors("other", ["Sale-A"], None)).State);
    }

    [Fact]
    public async Task ARetryWithoutFailedCursorsLeavesTheHandlerAlone()
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(lease, 8, Cursor("Sale-A", 4));

        var retried = await Store.RetryFailedCursors("receipts", None);

        Assert.Equal(0, retried);
        Assert.Equal(new HandlerOwnership(true, lease.Revision, 8), await Lease("receipts", "worker-a"));
    }

    [Fact]
    public async Task ResetsAHandlerToTheStart()
    {
        var lease = await Lease("receipts", "worker-a");
        await Save(lease, 8, Cursor("Sale-A", 4), Cursor("Sale-B", 1, CursorState.Failed));

        await Store.ResetHandler("receipts", None);

        Assert.Empty(await AllCursors());
        Assert.Equal(new HandlerOwnership(true, lease.Revision + 1, 0), await Lease("receipts", "worker-a"));
    }

    [Fact]
    public async Task AResetLeavesOtherHandlersAlone()
    {
        await Lease("receipts", "worker-a");
        var other = await Lease("other", "worker-a");
        await Store.SaveHandlerProgress(new HandlerProgress("other", "worker-a", other.Revision, 8, [Cursor("Sale-A", 4) with { HandlerName = "other" }]), None);

        await Store.ResetHandler("receipts", None);

        Assert.Single(await Store.LoadCursors("other", ["Sale-A"], None));
        Assert.Equal(new HandlerOwnership(true, other.Revision, 8), await Lease("other", "worker-a"));
    }

    [Theory]
    [InlineData("worker-a", 10, true)]
    [InlineData("worker-b", 10, false)]
    [InlineData("worker-b", 31, true)]
    public async Task GivesAHandlerLeaseToOneWorkerAtATime(string workerId, int afterSeconds, bool isHeld)
    {
        await Store.LeaseHandler("receipts", "worker-a", Now, TimeSpan.FromSeconds(30), None);

        var lease = await Store.LeaseHandler("receipts", workerId, Now.AddSeconds(afterSeconds), TimeSpan.FromSeconds(30), None);

        Assert.Equal(isHeld, lease.Held);
    }

    [Theory]
    [InlineData("worker-a", true)]
    [InlineData("worker-b", false)]
    public async Task OnlyItsHolderCanReleaseAHandler(string releasedBy, bool canBeTaken)
    {
        await Store.LeaseHandler("receipts", "worker-a", Now, TimeSpan.FromMinutes(5), None);

        await Store.ReleaseHandler("receipts", releasedBy, None);

        var lease = await Store.LeaseHandler("receipts", "worker-b", Now.AddSeconds(1), TimeSpan.FromMinutes(5), None);
        Assert.Equal(canBeTaken, lease.Held);
    }

    private Task<HandlerOwnership> Lease(string handlerName, string workerId)
    {
        return Store.LeaseHandler(handlerName, workerId, Now, TimeSpan.FromMinutes(1), None);
    }

    private Task<bool> Save(HandlerOwnership lease, long position, params HandlerCursor[] cursors)
    {
        return Store.SaveHandlerProgress(new HandlerProgress("receipts", "worker-a", lease.Revision, position, cursors), None);
    }

    private Task<IReadOnlyList<HandlerCursor>> AllCursors()
    {
        return Store.FindCursors(new CursorQuery("receipts", null, null, 100), None);
    }

    private static HandlerCursor Cursor(string stream, long position, CursorState state = CursorState.Active)
    {
        return new HandlerCursor("receipts", stream, position, state, 0, null, null);
    }
}
