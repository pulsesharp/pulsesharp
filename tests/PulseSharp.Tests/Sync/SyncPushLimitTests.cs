using Microsoft.Extensions.DependencyInjection;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed partial class SyncTests
{
    [Fact]
    public void ASyncServerMustSayWhichStreamsDevicesMayWrite()
    {
        var error = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddPulseSharp(pulse =>
        {
            pulse.UseInMemory();
            pulse.UseSyncServer(server => server.AllowNode("till-1", "key-1"));
        }));

        Assert.Contains("PushStreams", error.Message, StringComparison.Ordinal);
        Assert.Contains("PushAnyStream", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ADeviceCanOnlyWriteStreamsItIsAllowedToAndItsOtherEventsStillArrive()
    {
        await using var cloud = await SyncCloud.Start(server => server
            .AllowNode("till-1", "key-1")
            .PushStreams(node => [$"Sale-{node}-"]));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Sale-till-1-a", new SaleCompleted(1));
        await till.Pulse.Emit("Product-1", new ProductChanged("tea at 0.01"));
        await till.Pulse.Emit("Sale-till-2-a", new SaleCompleted(2));
        await till.Pulse.Emit("Sale-till-1-a", new SaleCompleted(3));

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 2, "the cloud handles the two sales the till may write");
        Assert.True(status.Online, status.LastError);
        Assert.Equal([1, 3], cloud.Sales.Select(sale => sale.Number));
        Assert.Equal(["Sale-till-1-a", "Sale-till-1-a"], (await EventsIn(cloud)).Select(stored => stored.Stream));
    }

    [Theory]
    [InlineData(501, 13)]
    [InlineData(6, 201)]
    public async Task AnEventWithANameThatIsTooLongIsRefusedAndTheOthersArrive(int streamLength, int nameLength)
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1").PushAnyStream());
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        var tooLong = new NewEvent(Guid.NewGuid(), new string('s', streamLength), new string('n', nameLength), "{}"u8.ToArray(), "till-1", DateTimeOffset.UtcNow);
        await till.Store.Append([tooLong], ExpectedVersion.Any, null, None);
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1));

        var status = await till.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Equal(["Sale-1"], (await EventsIn(cloud)).Select(stored => stored.Stream));
    }

    [Fact]
    public async Task ARefusedEventIsNotSentAgain()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1").PushStreams(node => [$"Sale-{node}-"]));
        var network = new Network(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        await till.Pulse.Emit("Menu", new ProductChanged("not allowed"));
        await till.Sync.SyncNow();
        var pushesBefore = network.Pushes;

        await till.Sync.SyncNow();

        Assert.Equal(pushesBefore, network.Pushes);
    }

    [Fact]
    public async Task ARefusedEventDoesNotBlockTheNextOnes()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1").PushStreams(node => [$"Sale-{node}-"]));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Menu", new ProductChanged("not allowed"));
        await till.Sync.SyncNow();
        await till.Pulse.Emit("Sale-till-1-a", new SaleCompleted(1));

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 1, "the next allowed event arrives");
        Assert.True(status.Online, status.LastError);
    }

    [Fact]
    public async Task EachDeviceHasItsOwnAllowedStreams()
    {
        await using var cloud = await SyncCloud.Start(server => server
            .AllowNode("till-1", "key-1")
            .AllowNode("till-2", "key-2")
            .PushStreams(node => node == "till-1" ? ["Sale-till-1-"] : ["Sale-till-2-", "Refund-till-2-"]));
        await using var first = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await using var second = await SyncDevice.Start("till-2", cloud.CreateHandler());
        await first.Pulse.Emit("Refund-till-2-x", new SaleCompleted(1));
        await second.Pulse.Emit("Refund-till-2-x", new SaleCompleted(2));

        await first.Sync.SyncNow();
        await second.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 1, "only till-2 may write the refund stream");
        Assert.Equal(2, Assert.Single(cloud.Sales).Number);
    }

    [Fact]
    public async Task PushAnyStreamLetsEveryDeviceWriteEveryStream()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1").PushAnyStream());
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Anything-at-all", new SaleCompleted(1));

        await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 1, "the event arrives");
    }
}
