using Microsoft.Extensions.DependencyInjection;
using PulseSharp.Stores;
using PulseSharp.Testing.InMemory;

namespace PulseSharp.Tests;

public sealed class DatabaseOutageTests
{
    [Theory]
    [InlineData(nameof(IPulseStore.LeaseHandler))]
    [InlineData(nameof(IPulseStore.ClaimNextJob))]
    public async Task ADatabaseThatIsAwayIsAskedLessAndLessOften(string method)
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore(), called => called == method ? StoreProbe.Failure.Before : StoreProbe.Failure.None);
        await using var host = await Start(store);

        await Task.Delay(1000);

        Assert.InRange(probe.Calls.Count(call => call.Method == method), 3, 10);
    }

    [Fact]
    public async Task ANewEventStartsTheHandlersAtOnceWhenTheDatabaseIsBack()
    {
        var isBack = new Flag();
        var handled = new Flag();
        var (store, probe) = StoreProbe.Around(
            new InMemoryStore(),
            called => isBack.IsSet || called == nameof(IPulseStore.Initialize) ? StoreProbe.Failure.None : StoreProbe.Failure.Before
        );
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.UseStore(store);
            pulse.Advanced.PollInterval = TimeSpan.FromMinutes(1);
            pulse.On<SaleCompleted>("sales", (_, _, _) =>
            {
                handled.Set();
                return Task.CompletedTask;
            });
        });
        await Eventually.True(() => probe.Calls.Any(call => call.Method == nameof(IPulseStore.LeaseHandler)), "the first try fails");
        isBack.Set();

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));

        await Eventually.True(() => handled.IsSet, "the event is handled long before the next try");
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 4)]
    [InlineData(6, 30)]
    [InlineData(1000, 30)]
    public void TheWaitDoublesUpToHalfAMinute(int failures, int seconds)
    {
        var settings = new PulseSharpBuilder(new ServiceCollection()).BuildSettings();

        var wait = settings.WaitAfter(failures);

        Assert.Equal(TimeSpan.FromSeconds(seconds), wait);
    }

    private static Task<TestHost> Start(IPulseStore store)
    {
        return TestHost.Start(pulse =>
        {
            pulse.UseStore(store);
            pulse.Advanced.PollInterval = TimeSpan.FromMilliseconds(20);
            pulse.On<SaleCompleted>("sales", (_, _, _) => Task.CompletedTask);
            pulse.OnJob<ImportProducts>((_, _, _) => Task.CompletedTask);
        });
    }
}
