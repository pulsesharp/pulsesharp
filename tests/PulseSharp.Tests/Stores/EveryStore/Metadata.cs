using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract partial class StoreTests
{
    private static readonly Dictionary<string, string> Shop = new() { ["shop"] = "a", ["user"] = "Zoë \"Z\" ☕" };

    [Fact]
    public async Task KeepsTheMetadataOfEachEvent()
    {
        NewEvent[] events = [Replicated("Sale-A", "till-1"), Replicated("Sale-A", "till-1") with { Metadata = MetadataJson.Write(Shop) }];

        await Store.Append(events, ExpectedVersion.Any, null, None);

        var stored = await Store.ReadStream("Sale-A", 0, 10, None);
        Assert.Null(stored[0].Metadata);
        Assert.Equal(Shop, MetadataJson.Read(stored[1].Metadata));
    }

    [Fact]
    public async Task KeepsTheMetadataOfReplicatedEvents()
    {
        NewEvent[] events = [Replicated("Sale-A", "till-1") with { Metadata = MetadataJson.Write(Shop) }, Replicated("Sale-B", "till-1")];

        await Store.AppendReplicated(events, None);

        var page = await Store.ReadForSync(new SyncQuery(0, null, null, [], 10), None);
        Assert.Equal(Shop, MetadataJson.Read(page.Events[0].Metadata));
        Assert.Null(page.Events[1].Metadata);
    }

    [Fact]
    public async Task KeepsTheMetadataOfAJob()
    {
        var with = new NewJob(Guid.NewGuid(), "ImportProducts", "{}"u8.ToArray(), Now, Now, MetadataJson.Write(Shop));
        var without = await AddJob(Now);
        await Store.AddJob(with, null, None);

        var jobs = await ClaimEveryDueJob();

        Assert.Equal(Shop, MetadataJson.Read(jobs.Single(job => job.JobId == with.JobId).Metadata));
        Assert.Null(jobs.Single(job => job.JobId == without).Metadata);
    }
}
