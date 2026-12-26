using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed partial class SyncTests
{
    [Theory]
    [InlineData("Product-1", """{"sku":"a\u0000b"}""")]
    [InlineData("Product\0-1", """{"sku":"tea"}""")]
    public async Task AnEventWithAZeroCharacterDoesNotBlockTheNextOnesOnPostgreSql(string stream, string data)
    {
        using var schema = TempSchema.CreateOrSkip();
        await using var cloud = await SyncCloud.Start(useStore: pulse => pulse.UsePostgreSql(schema.ConnectionString, schema.Name));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        var fromAnOlderVersion = new NewEvent(Guid.NewGuid(), stream, "ProductChanged", System.Text.Encoding.UTF8.GetBytes(data), "till-1", DateTimeOffset.UtcNow);
        await till.Store.Append([fromAnOlderVersion], ExpectedVersion.Any, null, None);
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1));

        var status = await till.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Equal(["Sale-1"], (await EventsIn(cloud)).Select(stored => stored.Stream));
    }
}
