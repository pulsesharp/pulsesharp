using PulseSharp.PostgreSql;

namespace PulseSharp.Tests;

public sealed class IncomingEventsMoverTests
{
    private static readonly CancellationToken None = CancellationToken.None;
    private readonly Counter _moves = new();

    [Fact]
    public async Task ManyReadersShareOneMove()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var mover = new IncomingEventsMover(async _ =>
        {
            _moves.Increment();
            await release.Task;
        });

        mover.EventsSaved(inOpenTransaction: false);
        var readers = Enumerable.Range(0, 100).Select(_ => mover.WaitUntilMoved(None)).ToList();
        await Task.Delay(100);
        release.SetResult();
        await Task.WhenAll(readers);

        Assert.InRange(_moves.Value, 1, 2);
    }

    [Fact]
    public async Task ReadersShareOneLookWithinASecondWhenNothingWasSaved()
    {
        await using var mover = new IncomingEventsMover(Count);

        for (var read = 0; read < 1000; read++)
        {
            await mover.WaitUntilMoved(None);
        }

        Assert.InRange(_moves.Value, 1, 2);
    }

    [Fact]
    public async Task AReaderLooksAgainAfterASecond()
    {
        await using var mover = new IncomingEventsMover(Count);
        await mover.WaitUntilMoved(None);
        await Task.Delay(1100);

        await mover.WaitUntilMoved(None);

        Assert.Equal(2, _moves.Value);
    }

    [Fact]
    public async Task NothingLooksForEventsWhileNobodyReadsOrSaves()
    {
        await using var mover = new IncomingEventsMover(Count);
        await mover.WaitUntilMoved(None);

        await Task.Delay(1100);

        Assert.Equal(1, _moves.Value);
    }

    [Fact]
    public async Task ASaveIsMovedWithoutAnyReader()
    {
        await using var mover = new IncomingEventsMover(Count);
        await mover.WaitUntilMoved(None);

        mover.EventsSaved(inOpenTransaction: false);

        await Eventually.True(() => _moves.Value == 2, "the save is moved in the background");
        await Eventually.StaysTrue(() => _moves.Value == 2, "one save needs one move");
    }

    [Fact]
    public async Task AnOpenTransactionIsLookedAtAFewTimesAndThenLeftAlone()
    {
        await using var mover = new IncomingEventsMover(Count);

        mover.EventsSaved(inOpenTransaction: true);

        await Task.Delay(2000);
        var looks = _moves.Value;
        await Eventually.StaysTrue(() => _moves.Value == looks, "the mover stopped looking");
        Assert.InRange(looks, 5, 10);
    }

    [Fact]
    public async Task AMoveThatFailsIsTriedAgain()
    {
        await using var mover = new IncomingEventsMover(async token =>
        {
            await Count(token);
            if (_moves.Value == 1)
            {
                throw new IOException("The database is away (on purpose).");
            }
        });

        mover.EventsSaved(inOpenTransaction: false);

        await Eventually.True(() => _moves.Value == 2, "the move is tried again");
    }

    private Task Count(CancellationToken cancellationToken)
    {
        _moves.Increment();

        return Task.CompletedTask;
    }
}
