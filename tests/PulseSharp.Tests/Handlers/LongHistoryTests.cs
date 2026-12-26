using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using PulseSharp.PostgreSql;
using PulseSharp.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract class LongHistoryTests : IDisposable
{
    private static readonly CancellationToken None = CancellationToken.None;

    private readonly List<IPulseStore> _stores = [];

    private protected abstract IPulseStore CreateStore();

    private IPulseStore OpenStore()
    {
        var store = CreateStore();

        _stores.Add(store);

        return store;
    }

    public virtual void Dispose()
    {
        foreach (var store in _stores.OfType<IAsyncDisposable>())
        {
            store.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }

        GC.SuppressFinalize(this);
    }

    [Fact]
    public async Task ARestartReadsOnFromTheSavedPositionInsteadOfTheWholeHistory()
    {
        var handled = new ConcurrentQueue<int>();
        await using (var first = await Start(OpenStore(), Record(handled)))
        {
            await EmitMany(first, "A", 1, 1200);
            await Eventually.True(() => handled.Count == 1200, "the first app handles everything");
        }
        handled.Clear();
        var (store, probe) = StoreProbe.Around(OpenStore());
        await using var second = await Start(store, Record(handled));

        await second.Pulse.Emit(new SaleStream("A"), new SaleCompleted(1201));

        await Eventually.True(() => handled.Count == 1, "the new event is handled");
        Assert.Equal([1201], handled);
        Assert.True(probe.ReadPositions()[0] >= 1200, $"the first read starts at {probe.ReadPositions()[0]}");
    }

    [Fact]
    public async Task AnEventTypeAddedToAHandlerIsHandledFromNowOn()
    {
        var handled = new ConcurrentQueue<int>();
        await HandleASaleAndPassARefund();
        await using var second = await TestHost.Start(pulse =>
        {
            pulse.UseStore(OpenStore());
            pulse.AddHandler<SaleCompleted, SalesAndRefunds>();
            pulse.AddHandler<SaleRefunded, SalesAndRefunds>();
        }, services => services.AddSingleton(handled));

        await second.Pulse.Emit(new SaleStream("B"), new SaleRefunded(3));

        await Eventually.True(() => !handled.IsEmpty, "the new refund is handled");
        await Eventually.StaysTrue(() => handled.Count == 1, "the old refund is not");
        Assert.Equal([3], handled);
    }

    [Fact]
    public async Task ANewHandlerGetsTheWholeHistory()
    {
        var handled = new ConcurrentQueue<int>();
        await HandleASaleAndPassARefund();

        await using var second = await TestHost.Start(pulse =>
        {
            pulse.UseStore(OpenStore());
            pulse.On<SaleRefunded>("refunds", (refund, _, _) =>
            {
                handled.Enqueue(refund.Number);
                return Task.CompletedTask;
            });
        });

        await Eventually.True(() => !handled.IsEmpty, "the new handler gets the old refund");
        Assert.Equal([2], handled);
    }

    [Fact]
    public async Task TheNextAppTakesOverAtOnceEvenWhenTheLastSaveFails()
    {
        var away = new Flag();
        var (store, probe) = StoreProbe.Around(OpenStore(), method =>
            away.IsSet && method == nameof(IPulseStore.SaveHandlerProgress) ? StoreProbe.Failure.Before : StoreProbe.Failure.None);
        var handled = new ConcurrentQueue<int>();
        await using (var first = await Start(store, Record(handled)))
        {
            await EmitMany(first, "A", 1, 5);
            await Eventually.True(() => first.Control.GetCursors().Result is [{ Position: 5 }], "the first app saves its progress");
            await first.Pulse.Emit(new SaleStream("A"), new SaleRefunded(6));
            await Eventually.True(() => probe.ReadPositions()[^1] == 6, "the handler has passed the refund");
            away.Set();
        }
        handled.Clear();
        await using var second = await Start(OpenStore(), Record(handled));

        await second.Pulse.Emit(new SaleStream("A"), new SaleCompleted(7));

        await Eventually.True(() => handled.Count == 1, "the second app does not wait for the lease to run out");
        Assert.Equal([7], handled);
    }

    [Fact]
    public async Task AHandlerForRareEventsDoesNotLookAtTheSameEventsAgain()
    {
        var (store, probe) = StoreProbe.Around(OpenStore());
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.UseStore(store);
            pulse.On<SaleRefunded>("refunds", (_, _, _) => Task.CompletedTask);
        });

        await EmitMany(host, "A", 1, 600);

        await Eventually.True(() => probe.ReadPositions() is [.., >= 600], "the handler reads on from the newest event");
        Assert.Empty(await host.Control.GetCursors());
    }

    [Fact]
    public async Task OnlyALimitedNumberOfEventsWaitsInMemory()
    {
        await EmitToManyStreams(streams: 40, eventsPerStream: 150);
        var (store, probe) = StoreProbe.Around(OpenStore());
        var started = new Counter();

        await using var host = await Start(store, async (_, _, cancellationToken) =>
        {
            started.Increment();
            await Task.Delay(Timeout.Infinite, cancellationToken);
        });

        await Eventually.True(() => started.Value == 8, "eight streams are being handled");
        await Eventually.StaysTrue(() => probe.ReadPositions().Max() <= 4000, "reading stops while events wait");
    }

    [Fact]
    public async Task EventsThatDoNotFitInMemoryAreAllHandledInTheEnd()
    {
        await EmitToManyStreams(streams: 40, eventsPerStream: 150);
        var handled = new ConcurrentQueue<int>();

        await using var host = await Start(OpenStore(), Record(handled));

        await Eventually.True(() => handled.Count == 6000, "every event is handled");
    }

    [Fact]
    public async Task AStreamWithALongBacklogDoesNotHoldUpAnother()
    {
        await using (var writer = await Start(OpenStore()))
        {
            await EmitMany(writer, "Busy", 1, 3000);
            await writer.Pulse.Emit(new SaleStream("Quiet"), new SaleCompleted(1));
        }
        var quietIsHandled = new Flag();

        await using var host = await Start(OpenStore(), async (sale, context, cancellationToken) =>
        {
            if (context.Stream == "Sale-Quiet")
            {
                quietIsHandled.Set();
                return;
            }
            if (sale.Number == 100)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
        });

        await Eventually.True(() => quietIsHandled.IsSet, "the quiet stream is handled while the busy one is stuck");
    }

    [Fact]
    public async Task AStreamWithALongBacklogIsHandledCompletelyAndInOrder()
    {
        var handled = new ConcurrentQueue<int>();
        await using (var writer = await Start(OpenStore()))
        {
            await EmitMany(writer, "Busy", 1, 3000);
        }

        await using var host = await Start(OpenStore(), Record(handled));

        await Eventually.True(() => handled.Count == 3000, "the busy stream catches up");
        await EventuallyAllActive(host);
        Assert.Equal(Enumerable.Range(1, 3000), handled);
    }

    [Fact]
    public async Task AStreamThatIsCatchingUpCarriesOnAfterARestart()
    {
        var handled = new ConcurrentQueue<int>();
        await StopInTheMiddleOfABacklog(handled);

        await using var second = await Start(OpenStore(), Record(handled));

        await Eventually.True(() => handled.Count == 2000, "the restarted app handles the rest");
        await EventuallyAllActive(second);
        Assert.Equal(Enumerable.Range(1, 2000), handled);
    }

    [Fact]
    public async Task ANewEventIsHandledAfterAStreamHasCaughtUp()
    {
        var handled = new ConcurrentQueue<int>();
        await StopInTheMiddleOfABacklog(handled);
        await using var second = await Start(OpenStore(), Record(handled));
        await Eventually.True(() => handled.Count == 2000, "the restarted app handles the rest");
        await EventuallyAllActive(second);

        await second.Pulse.Emit(new SaleStream("Busy"), new SaleCompleted(2001));

        await Eventually.True(() => handled.Count == 2001, "the new event is handled");
        Assert.Equal(2001, handled.Last());
    }

    [Fact]
    public async Task ARestartDoesNotStartAStoppedStream()
    {
        var works = new Flag();
        var broken = new ConcurrentQueue<int>();
        await StopAStreamAndPassIt(works, broken);
        works.Set();

        await using var second = await Start(OpenStore(), HandleUnlessBroken(works, broken));

        await Eventually.StaysTrue(() => broken.IsEmpty, "the stream stays stopped");
    }

    [Fact]
    public async Task ARetryHandlesEveryEventOfAStoppedStreamWhenTheHandlerIsFarPastThem()
    {
        var works = new Flag();
        var broken = new ConcurrentQueue<int>();
        await StopAStreamAndPassIt(works, broken);
        works.Set();
        await using var second = await Start(OpenStore(), HandleUnlessBroken(works, broken));

        var retried = await second.Control.RetryFailed();

        await Eventually.True(() => broken.Contains(10), "every waiting event is handled");
        Assert.Equal(1, retried);
        Assert.Equal(Enumerable.Range(1, 10), broken.Distinct());
    }

    [Fact]
    public async Task ANewEventIsHandledWhileAnotherStreamIsStillBusy()
    {
        var slowIsBusy = new Flag();
        var handled = new ConcurrentQueue<string>();
        await using var host = await Start(OpenStore(), async (_, context, cancellationToken) =>
        {
            if (context.Stream == "Sale-Slow")
            {
                slowIsBusy.Set();
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            handled.Enqueue(context.Stream);
        });
        await host.Pulse.Emit(new SaleStream("Slow"), new SaleCompleted(1));
        await Eventually.True(() => slowIsBusy.IsSet, "the slow stream is being handled");

        await host.Pulse.Emit(new SaleStream("Fast"), new SaleCompleted(1));

        await Eventually.True(() => handled.Count == 1, "the fast stream does not wait for the slow one");
        Assert.Equal(["Sale-Fast"], handled);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task NothingIsLostOrOutOfOrderWithFailuresDatabaseErrorsAndRestarts(int seed)
    {
        const int streams = 25;
        const int eventsPerRound = 1200;
        const int rounds = 4;
        var random = new Random(seed);
        var gate = new object();
        var highest = new Dictionary<string, long>();
        var problems = new ConcurrentQueue<string>();
        var calm = new Flag();
        bool Chance(int oneIn)
        {
            lock (gate)
            {
                return !calm.IsSet && random.Next(oneIn) == 0;
            }
        }
        Task Handle(SaleCompleted sale, EventContext context, CancellationToken cancellationToken)
        {
            if (Chance(150))
            {
                throw new InvalidOperationException("Failing on purpose.");
            }
            lock (gate)
            {
                var before = highest.GetValueOrDefault(context.Stream);
                if (context.StreamPosition > before + 1)
                {
                    problems.Enqueue($"{context.Stream} jumped from {before} to {context.StreamPosition}");
                }
                highest[context.Stream] = Math.Max(before, context.StreamPosition);
            }
            return Task.CompletedTask;
        }
        StoreProbe.Failure Fail(string method)
        {
            var isSave = method == nameof(IPulseStore.SaveHandlerProgress);
            var isRead = method is nameof(IPulseStore.ReadAfter) or nameof(IPulseStore.ReadStream) or nameof(IPulseStore.LoadCursors);
            return isSave && Chance(12) ? StoreProbe.Failure.Before
                : isSave && Chance(12) ? StoreProbe.Failure.After
                : isRead && Chance(40) ? StoreProbe.Failure.Before
                : StoreProbe.Failure.None;
        }
        var emitted = new int[streams];
        bool IsComplete()
        {
            return Missing().Count == 0;
        }
        List<string> Missing()
        {
            lock (gate)
            {
                return Enumerable
                    .Range(0, streams)
                    .Where(stream => highest.GetValueOrDefault($"Sale-{stream}") != emitted[stream])
                    .Select(stream => $"Sale-{stream} at {highest.GetValueOrDefault($"Sale-{stream}")} of {emitted[stream]}")
                    .ToList();
            }
        }

        for (var round = 0; round < rounds; round++)
        {
            var (store, _) = StoreProbe.Around(OpenStore(), Fail);
            await using var host = await Start(store, Handle, maxAttempts: 2);
            for (var sent = 0; sent < eventsPerRound; sent += 20)
            {
                int stream;
                lock (gate)
                {
                    stream = random.Next(3) == 0 ? 0 : random.Next(streams);
                }
                await EmitMany(host, $"{stream}", emitted[stream] + 1, 20);
                emitted[stream] += 20;
            }
            await Task.Delay(100);
            await host.Control.RetryFailed();
        }
        calm.Set();
        await using var last = await Start(OpenStore(), Handle, maxAttempts: 2);
        await last.Control.RetryFailed();

        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < deadline && !IsComplete())
        {
            await Task.Delay(20);
        }
        Assert.Empty(problems);
        Assert.True(IsComplete(), $"Not handled: {string.Join("; ", Missing())}; cursors: {string.Join("; ", await last.Control.GetCursors())}");
        await EventuallyAllActive(last);
    }

    private async Task HandleASaleAndPassARefund()
    {
        var (store, probe) = StoreProbe.Around(OpenStore());

        await using var host = await Start(store, (_, _, _) => Task.CompletedTask);
        await host.Pulse.Emit(new SaleStream("A"), new SaleCompleted(1));

        await Eventually.True(() => host.Control.GetCursors().Result.Count == 1, "the sale is handled and saved");

        await host.Pulse.Emit(new SaleStream("B"), new SaleRefunded(2));

        await Eventually.True(() => probe.ReadPositions() is [.., 2], "the handler has passed both events");
    }

    private async Task EmitToManyStreams(int streams, int eventsPerStream)
    {
        await using var writer = await Start(OpenStore());

        for (var stream = 0; stream < streams; stream++)
        {
            await EmitMany(writer, $"{stream}", 1, eventsPerStream);
        }
    }

    private async Task StopInTheMiddleOfABacklog(ConcurrentQueue<int> handled)
    {
        await using (var writer = await Start(OpenStore()))
        {
            await EmitMany(writer, "Busy", 1, 2000);
        }

        await using var host = await Start(OpenStore(), async (sale, _, cancellationToken) =>
        {
            if (sale.Number == 700)
            {
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }

            handled.Enqueue(sale.Number);
        });

        await Eventually.True(() => handled.Count == 699, "the app gets stuck on event 700");

        await Eventually.True(
            () => host.Control.GetCursors("recorder").Result.Single() is { State: CursorState.CatchingUp, Position: 699 },
            "the cursor says that the stream is catching up"
        );
    }

    private async Task StopAStreamAndPassIt(Flag works, ConcurrentQueue<int> broken)
    {
        await using var host = await Start(OpenStore(), HandleUnlessBroken(works, broken));

        await EmitMany(host, "Broken", 1, 5);

        await Eventually.True(() => host.Control.GetCursors(state: CursorState.Failed).Result.Count == 1, "the stream stops");

        await EmitMany(host, "Healthy", 1, 1500);
        await EmitMany(host, "Broken", 6, 5);

        await Eventually.True(() => host.Control.GetCursors().Result.Any(cursor => cursor is { Stream: "Sale-Healthy", Position: 1500 }), "the other stream carries on");
    }

    private static Func<SaleCompleted, EventContext, CancellationToken, Task> HandleUnlessBroken(Flag works, ConcurrentQueue<int> broken)
    {
        return (sale, context, _) =>
        {
            if (context.Stream != "Sale-Broken")
            {
                return Task.CompletedTask;
            }

            if (!works.IsSet)
            {
                throw new InvalidOperationException("Not yet.");
            }

            broken.Enqueue(sale.Number);

            return Task.CompletedTask;
        };
    }

    private static Func<SaleCompleted, EventContext, CancellationToken, Task> Record(ConcurrentQueue<int> handled)
    {
        return (sale, _, _) =>
        {
            handled.Enqueue(sale.Number);

            return Task.CompletedTask;
        };
    }

    private static Task<TestHost> Start(
        IPulseStore store,
        Func<SaleCompleted, EventContext, CancellationToken, Task>? handler = null,
        int maxAttempts = 1
    )
    {
        return TestHost.Start(pulse =>
        {
            pulse.UseStore(store);
            pulse.MaxAttempts = maxAttempts;

            if (handler is not null)
            {
                pulse.On("recorder", handler);
            }
        });
    }

    private static Task EmitMany(TestHost host, string stream, int from, int count)
    {
        var sales = Enumerable.Range(from, count).Select(number => (object)new SaleCompleted(number)).ToList();

        return host.Pulse.EmitAll(new SaleStream(stream), sales, None);
    }

    private static async Task EventuallyAllActive(TestHost host)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);

        while (true)
        {
            var cursors = await host.Control.GetCursors();
            var behind = cursors.Where(cursor => cursor.State != CursorState.Active).ToList();

            if (behind.Count == 0)
            {
                return;
            }

            Assert.True(DateTime.UtcNow < deadline, $"Not caught up: {string.Join("; ", behind)}");

            await Task.Delay(20);
        }
    }
}

[HandlerName("recorder")]
public sealed class SalesAndRefunds(ConcurrentQueue<int> handled) : IEventHandler<SaleCompleted>, IEventHandler<SaleRefunded>
{
    public Task Handle(SaleCompleted sale, EventContext context, CancellationToken cancellationToken)
    {
        handled.Enqueue(sale.Number);

        return Task.CompletedTask;
    }

    public Task Handle(SaleRefunded refund, EventContext context, CancellationToken cancellationToken)
    {
        handled.Enqueue(refund.Number);

        return Task.CompletedTask;
    }
}

public sealed class SqliteLongHistoryTests : LongHistoryTests
{
    private readonly TempDatabase _database = new();

    private protected override IPulseStore CreateStore()
    {
        return new SqliteStore(_database.ConnectionString);
    }

    public override void Dispose()
    {
        _database.Dispose();
        base.Dispose();
    }
}

public sealed class PostgreSqlLongHistoryTests : LongHistoryTests
{
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    private protected override IPulseStore CreateStore()
    {
        return new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
    }

    public override void Dispose()
    {
        base.Dispose();
        _schema.Dispose();
    }
}
