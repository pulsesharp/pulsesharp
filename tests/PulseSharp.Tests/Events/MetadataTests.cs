using System.Collections.Concurrent;

namespace PulseSharp.Tests;

public sealed class MetadataTests
{
    private static readonly Dictionary<string, string> ByAnna = new() { ["user"] = "anna", ["reason"] = "Größe \"L\" ☕" };

    [Fact]
    public async Task AHandlerGetsTheMetadataOfTheEvent()
    {
        var received = new ConcurrentQueue<IReadOnlyDictionary<string, string>>();
        await using var host = await StartRecorder(received);

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ByAnna });

        await Eventually.True(() => received.Count == 1, "the event is handled");
        Assert.Equal(ByAnna, received.Single());
    }

    [Fact]
    public async Task EveryEventOfOneEmitAllHasTheMetadata()
    {
        var received = new ConcurrentQueue<IReadOnlyDictionary<string, string>>();
        await using var host = await StartRecorder(received);

        await host.Pulse.EmitAll("Sale-1", [new SaleCompleted(1), new SaleCompleted(2)], new EmitOptions { Metadata = ByAnna });

        await Eventually.True(() => received.Count == 2, "both events are handled");
        Assert.All(received, metadata => Assert.Equal(ByAnna, metadata));
    }

    [Fact]
    public async Task AJobHandlerGetsTheMetadataOfTheJob()
    {
        var received = new ConcurrentQueue<IReadOnlyDictionary<string, string>>();
        await using var host = await StartRecorder(received);

        await host.Pulse.Enqueue(new ImportProducts("prices.csv"), new EnqueueOptions { Metadata = ByAnna });

        await Eventually.True(() => received.Count == 1, "the job ran");
        Assert.Equal(ByAnna, received.Single());
    }

    [Fact]
    public async Task WithoutMetadataAHandlerGetsAnEmptyList()
    {
        var received = new ConcurrentQueue<IReadOnlyDictionary<string, string>>();
        await using var host = await StartRecorder(received);

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await host.Pulse.Enqueue(new ImportProducts("prices.csv"));

        await Eventually.True(() => received.Count == 2, "the event and the job are handled");
        Assert.All(received, Assert.Empty);
    }

    [Fact]
    public async Task MetadataCanBeAsLongAsTheLimits()
    {
        var received = new ConcurrentQueue<IReadOnlyDictionary<string, string>>();
        await using var host = await StartRecorder(received);
        var longest = Enumerable.Range(0, 20).ToDictionary(number => $"{number:00}{new string('k', 98)}", _ => new string('v', 500));

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = longest });

        await Eventually.True(() => received.Count == 1, "the event is handled");
        Assert.Equal(longest, received.Single());
    }

    [Theory]
    [MemberData(nameof(MetadataOverTheLimits))]
    public async Task MetadataOverALimitIsRefused(Dictionary<string, string> metadata, string message)
    {
        await using var host = await StartRecorder([]);

        var emit = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = metadata }));
        var emitAll = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.EmitAll("Sale-1", [new SaleCompleted(1)], new EmitOptions { Metadata = metadata }));
        var enqueue = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.Enqueue(new ImportProducts("a.csv"), new EnqueueOptions { Metadata = metadata }));

        Assert.All([emit, emitAll, enqueue], error => Assert.Contains(message, error.Message, StringComparison.Ordinal));
    }

    public static TheoryData<Dictionary<string, string>, string> MetadataOverTheLimits()
    {
        return new TheoryData<Dictionary<string, string>, string>
        {
            { Enumerable.Range(0, 21).ToDictionary(number => $"key-{number}", _ => "value"), "has 21 keys. At most 20" },
            { new Dictionary<string, string> { [new string('k', 101)] = "value" }, "has 101 characters. At most 100" },
            { new Dictionary<string, string> { ["user"] = new('v', 501) }, "'user' has 501 characters. At most 500" },
            { new Dictionary<string, string> { [" "] = "value" }, "key must not be empty" },
            { new Dictionary<string, string> { ["user"] = null! }, "'user' is null" },
            { new Dictionary<string, string> { ["user"] = "a\0b" }, "must not contain the character \\0" }
        };
    }

    private static Task<TestHost> StartRecorder(ConcurrentQueue<IReadOnlyDictionary<string, string>> received)
    {
        return TestHost.Start(pulse =>
        {
            pulse.On<SaleCompleted>("recorder", (_, context, _) =>
            {
                received.Enqueue(context.Metadata);

                return Task.CompletedTask;
            });

            pulse.OnJob<ImportProducts>((_, context, _) =>
            {
                received.Enqueue(context.Metadata);

                return Task.CompletedTask;
            });
        });
    }
}
