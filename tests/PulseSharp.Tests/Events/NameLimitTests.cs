namespace PulseSharp.Tests;

public sealed class NameLimitTests
{
    private const string EventNameThatIsTooLong =
        "a-name-that-goes-on-and-on-a-name-that-goes-on-and-on-a-name-that-goes-on-and-on-a-name-that-goes-on-and-on-" +
        "a-name-that-goes-on-and-on-a-name-that-goes-on-and-on-a-name-that-goes-on-and-on-a-name-that-goes-on-and-on";

    [Fact]
    public async Task AStreamCanHave500Characters()
    {
        await using var host = await TestHost.Start(_ => { });

        var result = await host.Pulse.Emit(new string('a', 500), new SaleCompleted(1));

        Assert.Equal(1, result.StreamPosition);
    }

    [Fact]
    public async Task ALongerStreamIsRefused()
    {
        await using var host = await TestHost.Start(_ => { });

        var error = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Emit(new string('a', 501), new SaleCompleted(1)));

        Assert.Contains("has 501 characters", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnEventNameThatIsTooLongIsRefused()
    {
        await using var host = await TestHost.Start(_ => { });

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => host.Pulse.Emit("Sale-1", new EventWithALongName()));

        Assert.Contains("[EventName", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AHandlerNameThatIsTooLongStopsTheStart()
    {
        var name = new string('a', 201);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => TestHost.Start(pulse => pulse.On<SaleCompleted>(name, (_, _, _) => Task.CompletedTask)));

        Assert.Contains("has 201 characters", error.Message, StringComparison.Ordinal);
    }

    [EventName(EventNameThatIsTooLong)]
    private sealed record EventWithALongName;
}
