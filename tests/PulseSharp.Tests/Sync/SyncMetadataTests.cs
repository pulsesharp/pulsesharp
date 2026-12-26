using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed partial class SyncTests
{
    private static readonly Dictionary<string, string> ClaimsShopB = new() { ["shop"] = "b", ["app"] = "2.1" };

    [Fact]
    public async Task MetadataOfADeviceIsNotSavedByDefault()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ClaimsShopB });

        await till.Sync.SyncNow();

        Assert.Null(Assert.Single(await EventsIn(cloud)).Metadata);
    }

    [Fact]
    public async Task TheServerReplacesTheMetadataOfADevice()
    {
        await using var cloud = await SyncCloud.Start(server => server
            .AllowNode("till-1", "key-1")
            .PushAnyStream()
            .PushMetadata((node, _) => new Dictionary<string, string> { ["shop"] = $"shop of {node}" }));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ClaimsShopB });
        await till.Pulse.Emit("Sale-1", new SaleCompleted(2));

        await till.Sync.SyncNow();

        var saved = (await EventsIn(cloud)).Select(stored => MetadataJson.Read(stored.Metadata)).ToList();
        Assert.Equal(2, saved.Count);
        Assert.All(saved, metadata => Assert.Equal([new KeyValuePair<string, string>("shop", "shop of till-1")], metadata));
    }

    [Fact]
    public async Task TheServerCanKeepAPartOfWhatADeviceSent()
    {
        await using var cloud = await SyncCloud.Start(server => server
            .AllowNode("till-1", "key-1")
            .PushAnyStream()
            .PushMetadata((_, sent) => new Dictionary<string, string> { ["app"] = sent["app"] }));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ClaimsShopB });

        await till.Sync.SyncNow();

        var metadata = MetadataJson.Read(Assert.Single(await EventsIn(cloud)).Metadata);
        Assert.Equal([new KeyValuePair<string, string>("app", "2.1")], metadata);
    }

    [Fact]
    public async Task ADeviceGetsTheMetadataOfTheServer()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await cloud.Pulse.Emit("Product-1", new ProductChanged("tea"), new EmitOptions { Metadata = ClaimsShopB });

        await till.Sync.SyncNow();

        var stored = Assert.Single(await till.Store.ReadStream("Product-1", 0, 10, None));
        Assert.Equal(ClaimsShopB, MetadataJson.Read(stored.Metadata));
    }

    [Fact]
    public async Task AnEventWithTooMuchMetadataIsRefusedAndTheOthersArrive()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1").PushAnyStream().PushMetadata((_, sent) => sent));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        var tooMuch = MetadataJson.Write(new Dictionary<string, string> { ["note"] = new('x', 501) });
        await till.Store.Append([new NewEvent(Guid.NewGuid(), "Sale-1", "SaleCompleted", "{\"number\":1}"u8.ToArray(), "till-1", DateTimeOffset.UtcNow, tooMuch)], ExpectedVersion.Any, null, None);
        await till.Pulse.Emit("Sale-2", new SaleCompleted(2), new EmitOptions { Metadata = ClaimsShopB });

        var status = await till.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Equal(["Sale-2"], (await EventsIn(cloud)).Select(stored => stored.Stream));
    }
}
