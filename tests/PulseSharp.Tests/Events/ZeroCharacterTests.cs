using System.Text;
using PulseSharp.Helpers;

namespace PulseSharp.Tests;

public sealed class ZeroCharacterTests
{
    [Theory]
    [InlineData("""{"a":"b"}""", false)]
    [InlineData("""{"a":"\u0000"}""", true)]
    [InlineData("""{"\u0000":1}""", true)]
    [InlineData("""{"a":"\\u0000"}""", false)]
    [InlineData("""{"a":"\\\u0000"}""", true)]
    [InlineData("""{"a":"\\u0000 and \u0000"}""", true)]
    [InlineData("""{"a":"\u00001"}""", true)]
    [InlineData("""{"a":"\u0001"}""", false)]
    public void FindsAZeroCharacterInJson(string json, bool expected)
    {
        var found = ZeroCharacter.IsIn(Encoding.UTF8.GetBytes(json));

        Assert.Equal(expected, found);
    }

    [Fact]
    public async Task DataWithAZeroCharacterIsRefused()
    {
        await using var host = await TestHost.Start(_ => { });

        var emit = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Emit("Product-1", new ProductChanged("a\0b")));
        var emitAll = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.EmitAll("Product-1", new ProductChanged("tea"), new ProductChanged("a\0b")));
        var enqueue = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Enqueue(new ImportProducts("a\0b")));

        Assert.All([emit, emitAll, enqueue], error => Assert.Contains("contains the character \\0", error.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task AStreamNameWithAZeroCharacterIsRefused()
    {
        await using var host = await TestHost.Start(_ => { });

        await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Emit("Sale\0-1", new SaleCompleted(1)));
    }
}
