using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class WorkCheckerTests
{
    private static readonly WorkStatus Nothing = new(5, 1, null, HasEventsToMove: false, HasFreeHandler: false);

    [Fact]
    public async Task ItWakesNobodyWhenNothingHappens()
    {
        await using var checker = new RunningChecker(Nothing);
        await checker.Checks(3);
        var before = checker.WakeUps;

        await checker.Checks(5);

        Assert.Equal(before, checker.WakeUps);
    }

    public static TheoryData<string> Changes => ["an event", "a control change", "a due job"];

    [Theory]
    [MemberData(nameof(Changes))]
    public async Task ItWakesTheRunnersOnceForAChange(string change)
    {
        await using var checker = new RunningChecker(Nothing);
        await checker.Checks(3);
        var before = checker.WakeUps;

        checker.Status = change switch
        {
            "an event" => Nothing with { NewestEvent = 6 },
            "a control change" => Nothing with { ControlChanges = 2 },
            _ => Nothing with { FirstDueJob = 1 }
        };
        await checker.Checks(5);

        Assert.Equal(before + 1, checker.WakeUps);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task ItWakesTheRunnersUntilTheyHaveDoneTheirWork(bool hasEventsToMove, bool hasFreeHandler)
    {
        await using var checker = new RunningChecker(Nothing with { HasEventsToMove = hasEventsToMove, HasFreeHandler = hasFreeHandler });
        await checker.Checks(3);
        var before = checker.WakeUps;

        await checker.Checks(5);

        Assert.True(checker.WakeUps >= before + 4, $"{before} wake-ups became {checker.WakeUps}");
    }

    [Fact]
    public async Task ItChecksLessOftenWhileMessagesArrive()
    {
        await using var checker = new RunningChecker(Nothing, isListening: true);

        await Task.Delay(TimeSpan.FromSeconds(1));

        Assert.Equal(0, checker.CheckCount);
    }

    [Fact]
    public async Task AfterAnOutageItChecksAtTheFirstSignOfLife()
    {
        await using var checker = new RunningChecker(null, pollInterval: TimeSpan.FromSeconds(2));
        await checker.Checks(1);
        checker.Status = Nothing;

        checker.Signal.Notify();

        await checker.Checks(1).WaitAsync(TimeSpan.FromSeconds(1));
    }

    private sealed class RunningChecker : IAsyncDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private readonly FakeStore _store;
        private readonly Task _running;
        private readonly Task _counting;
        private int _wakeUps;

        public RunningChecker(WorkStatus? status, bool isListening = false, TimeSpan? pollInterval = null)
        {
            var builder = new PulseSharpBuilder(new ServiceCollection()) { Advanced = { PollInterval = pollInterval ?? TimeSpan.FromMilliseconds(20) } };
            var store = DispatchProxy.Create(typeof(IListeningStore), typeof(FakeStore));

            _store = (FakeStore)store;
            _store.Status = status;
            _store.IsListening = isListening;

            _counting = CountWakeUps();
            _running = new WorkChecker((IListeningStore)store, Signal, "test", builder.BuildSettings(), TimeProvider.System, NullLogger.Instance).Run(_stop.Token);
        }

        public WakeUpSignal Signal { get; } = new();

        public int WakeUps => Volatile.Read(ref _wakeUps);

        public int CheckCount => _store.CheckCount;

        public WorkStatus? Status
        {
            set => _store.Status = value;
        }

        public async Task Checks(int times)
        {
            var wanted = CheckCount + times;

            await Eventually.True(() => CheckCount >= wanted, $"it checks {times} times");

            await Task.Delay(20);
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await Task.WhenAll(_running, _counting);

            _stop.Dispose();
        }

        private async Task CountWakeUps()
        {
            while (!_stop.IsCancellationRequested)
            {
                await Signal.Next.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

                if (!_stop.IsCancellationRequested)
                {
                    Interlocked.Increment(ref _wakeUps);
                }
            }
        }
    }

    internal class FakeStore : DispatchProxy
    {
        private int _checkCount;

        public WorkStatus? Status { get; set; }

        public bool IsListening { get; set; }

        public int CheckCount => Volatile.Read(ref _checkCount);

        protected override object Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod!.Name != nameof(IListeningStore.RenewLeasesAndCheckForWork))
            {
                return IsListening;
            }

            Interlocked.Increment(ref _checkCount);

            return Status is { } status ? Task.FromResult(status) : Task.FromException<WorkStatus>(new IOException("The database is away (on purpose)."));
        }
    }
}
