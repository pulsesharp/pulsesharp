using System.Net;

namespace PulseSharp.Tests;

public sealed partial class SyncTests
{
    [Theory]
    [InlineData(3, 0)]
    [InlineData(120, 1)]
    public async Task ALostAnswerToAPushNeitherLosesNorRepeatsAnEvent(int sales, int pushesBefore)
    {
        await using var cloud = await SyncCloud.Start();
        var network = new BadNetwork(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network, sync => sync.BatchSize = 50);
        await till.Sync.SyncNow();
        network.LoseTheAnswerTo("/push", times: 1, afterRequests: pushesBefore);
        await EmitSales(till, sales);
        await SyncUntilTheFaultIsMet(till, network);

        var recovered = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == sales, "the cloud handles every sale");
        await Eventually.StaysTrue(() => cloud.Sales.Count == sales, "the cloud handles each sale once");
        Assert.True(recovered.Online, recovered.LastError);
        Assert.Equal(Enumerable.Range(1, sales), cloud.Sales.Select(sale => sale.Number).Order());
        Assert.Equal(sales, (await EventsIn(cloud)).Count);
    }

    [Fact]
    public async Task AServerErrorAfterTheServerSavedTheEventsNeverSavesThemTwice()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new BadNetwork(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        await till.Sync.SyncNow();
        network.ReplyAfterSaving("/push", HttpStatusCode.BadGateway, times: 1);
        await EmitSales(till, 3);
        await SyncUntilTheFaultIsMet(till, network);

        var recovered = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 3, "the cloud handles the three sales");
        await Eventually.StaysTrue(() => cloud.Sales.Count == 3, "the cloud handles each sale once");
        Assert.True(recovered.Online, recovered.LastError);
    }

    [Fact]
    public async Task ALostAnswerToAPullNeitherLosesNorRepeatsAnEvent()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new BadNetwork(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        await till.Sync.SyncNow();
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));
        await cloud.Pulse.Emit("Product-2", new ProductChanged("B"));
        network.LoseTheAnswerTo("/pull", times: 1);
        await SyncUntilTheFaultIsMet(till, network);

        var recovered = await till.Sync.SyncNow();

        await Eventually.True(() => till.Products.Count == 2, "the till handles both products");
        await Eventually.StaysTrue(() => till.Products.Count == 2, "the till handles each product once");
        Assert.True(recovered.Online, recovered.LastError);
    }

    [Fact]
    public async Task APushTheServerRefusesDoesNotStopTheDeviceFromReceiving()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new BadNetwork(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        network.RefuseAlways("/push", HttpStatusCode.BadRequest);
        await till.Pulse.Emit(new SaleCompleted(1));
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => till.Products.Count == 1, "the till still receives the product");
        Assert.False(status.Online);
        Assert.Contains("refused", status.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APullTheServerRefusesDoesNotStopTheDeviceFromSending()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new BadNetwork(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        network.RefuseAlways("/pull", HttpStatusCode.InternalServerError);
        await till.Pulse.Emit(new SaleCompleted(1));

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 1, "the cloud still receives the sale");
        Assert.False(status.Online);
    }

    private static async Task EmitSales(SyncDevice till, int count)
    {
        for (var number = 1; number <= count; number++)
        {
            await till.Pulse.Emit(new SaleCompleted(number));
        }
    }

    private static async Task SyncUntilTheFaultIsMet(SyncDevice till, BadNetwork network)
    {
        for (var attempt = 0; attempt < 10; attempt++)
        {
            if (network.IsGoodAgain)
            {
                return;
            }

            await till.Sync.SyncNow();
        }

        Assert.Fail("The network fault was never met.");
    }

    private sealed class BadNetwork(HttpMessageHandler server) : DelegatingHandler(server)
    {
        private readonly List<Fault> _faults = [];

        public bool IsGoodAgain
        {
            get
            {
                lock (_faults)
                {
                    return _faults.All(fault => fault.TimesLeft == 0);
                }
            }
        }

        public void LoseTheAnswerTo(string path, int times, int afterRequests = 0)
        {
            Add(new Fault(path, FaultKind.LoseAnswer, HttpStatusCode.OK, times, afterRequests));
        }

        public void ReplyAfterSaving(string path, HttpStatusCode status, int times)
        {
            Add(new Fault(path, FaultKind.ReplyAfterServerSaved, status, times, 0));
        }

        public void RefuseAlways(string path, HttpStatusCode status)
        {
            Add(new Fault(path, FaultKind.Refuse, status, int.MaxValue, 0));
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var fault = Take(request.RequestUri!.AbsolutePath);

            if (fault is { Kind: FaultKind.Refuse })
            {
                return new HttpResponseMessage(fault.Status) { Content = new StringContent("Refused on purpose.") };
            }

            var response = await base.SendAsync(request, cancellationToken);

            if (fault is null)
            {
                return response;
            }

            response.Dispose();

            if (fault.Kind == FaultKind.LoseAnswer)
            {
                throw new HttpRequestException("The connection was lost.");
            }

            return new HttpResponseMessage(fault.Status);
        }

        private void Add(Fault fault)
        {
            lock (_faults)
            {
                _faults.Add(fault);
            }
        }

        private Fault? Take(string path)
        {
            lock (_faults)
            {
                var fault = _faults.FirstOrDefault(candidate => path.EndsWith(candidate.Path, StringComparison.Ordinal) && candidate.TimesLeft > 0);

                if (fault is null)
                {
                    return null;
                }

                if (fault.SkipFirst > 0)
                {
                    fault.SkipFirst--;

                    return null;
                }

                fault.TimesLeft--;

                return fault;
            }
        }

        private enum FaultKind
        {
            LoseAnswer,
            ReplyAfterServerSaved,
            Refuse
        }

        private sealed class Fault(string path, FaultKind kind, HttpStatusCode status, int times, int skipFirst)
        {
            public string Path { get; } = path;

            public FaultKind Kind { get; } = kind;

            public HttpStatusCode Status { get; } = status;

            public int TimesLeft { get; set; } = times;

            public int SkipFirst { get; set; } = skipFirst;
        }
    }
}
