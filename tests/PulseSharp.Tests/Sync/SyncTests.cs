using System.Collections.Concurrent;
using System.Net;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp.Stores;
using PulseSharp.Sync;
using PulseSharp.Sync.Server;

namespace PulseSharp.Tests;

public sealed record ProductChanged(string Sku);

public sealed partial class SyncTests
{
    private static readonly CancellationToken None = CancellationToken.None;

    [Fact]
    public async Task SendsTheDeviceEventsToTheCloud()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await EmitSales(till, 3);

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 3, "the cloud handles the three sales");
        Assert.True(status.Online, status.LastError);
        Assert.NotNull(status.LastSyncedAt);
        Assert.Equal(3, (await EventsIn(cloud)).Count);
    }

    [Fact]
    public async Task DoesNotSendAnEventTwice()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await EmitSales(till, 3);
        await till.Sync.SyncNow();

        await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 3, "the cloud handles the three sales");
        await Eventually.StaysTrue(() => cloud.Sales.Count == 3, "the cloud handles each sale once");
        Assert.Equal(3, (await EventsIn(cloud)).Count);
    }

    [Fact]
    public async Task ReceivesCloudEvents()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));

        await till.Sync.SyncNow();

        await Eventually.True(() => till.Products.Count == 1, "the till handles the cloud's event");
        Assert.Equal("cloud", Assert.Single(await EventsIn(till)).Origin);
    }

    [Fact]
    public async Task DoesNotSendCloudEventsBack()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));
        await till.Sync.SyncNow();

        await till.Sync.SyncNow();

        Assert.Single(await EventsIn(cloud));
    }

    [Fact]
    public async Task PassesEventsFromOneTillToAnother()
    {
        await using var cloud = await SyncCloud.Start();
        await using var first = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await using var second = await SyncDevice.Start("till-2", cloud.CreateHandler());
        var emitted = await first.Pulse.Emit(new SaleCompleted(1));
        await first.Sync.SyncNow();

        await second.Sync.SyncNow();

        var received = Assert.Single(await EventsIn(second));
        Assert.Equal((emitted.EventId, "till-1"), (received.EventId, received.Origin));
    }

    [Fact]
    public async Task AnEventThatWasPassedOnDoesNotComeBack()
    {
        await using var cloud = await SyncCloud.Start();
        await using var first = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await using var second = await SyncDevice.Start("till-2", cloud.CreateHandler());
        await first.Pulse.Emit(new SaleCompleted(1));
        await first.Sync.SyncNow();
        await second.Sync.SyncNow();
        await second.Sync.SyncNow();

        await first.Sync.SyncNow();

        Assert.Single(await EventsIn(cloud));
        Assert.Single(await EventsIn(first));
    }

    [Theory]
    [InlineData("key-1", "\"events\":[]")]
    [InlineData("key-2", "\"origin\":\"till-1\"")]
    public async Task NeverSendsANodeItsOwnEvents(string key, string expected)
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await till.Pulse.Emit(new SaleCompleted(1));
        await till.Sync.SyncNow();
        using var http = cloud.CreateClient();

        var answer = await Pull(http, key);

        Assert.Contains(expected, answer, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReceivesOnlyTheRequestedStreams()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler(), sync => sync.PullStreams.Add("Product-"));
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));
        await cloud.Pulse.Emit("Secret-1", new ProductChanged("B"));

        await till.Sync.SyncNow();

        var received = Assert.Single((await till.Store.ReadForSync(new SyncQuery(0, null, null, [], 100), None)).Events);
        Assert.Equal("Product-1", received.Stream);
    }

    [Fact]
    public async Task ANodeReceivesOnlyWhatTheServerAllows()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1", "Product-").PushAnyStream());
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));
        await cloud.Pulse.Emit("Secret-1", new ProductChanged("B"));

        var status = await till.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Equal("Product-1", Assert.Single(await EventsIn(till)).Stream);
    }

    [Fact]
    public async Task APullMovesOnPastEventsTheNodeMayNotReceive()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1", "shop-a/").PushAnyStream());
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler());
        for (var number = 0; number < 20; number++)
        {
            await cloud.Pulse.Emit("shop-b/Product-1", new ProductChanged($"{number}"));
        }

        await till.Sync.SyncNow();

        Assert.Equal(20, await till.Store.LoadSyncPosition("cloud", SyncDirection.Pull, None));
        Assert.Empty(till.Products);
    }

    [Fact]
    public async Task ANodeThatAsksForMoreThanItMayReceiveIsRefused()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("till-1", "key-1", "Product-").PushAnyStream());
        await using var greedy = await SyncDevice.Start("till-1", cloud.CreateHandler(), sync => sync.PullStreams.Add("Secret-"));

        var status = await greedy.Sync.SyncNow();

        Assert.False(status.Online);
        Assert.Contains("may not receive streams starting with 'Secret-'", status.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RefusesAnUnknownKey()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler(), key: "wrong-key");
        await till.Pulse.Emit(new SaleCompleted(1));

        var status = await till.Sync.SyncNow();

        Assert.False(status.Online);
        Assert.Contains("401", status.LastError, StringComparison.Ordinal);
        Assert.Empty((await cloud.Store.ReadForSync(new SyncQuery(0, null, null, [], 100), None)).Events);
    }

    [Fact]
    public async Task RefusesEventsThatCameFromAnotherNode()
    {
        await using var cloud = await SyncCloud.Start();
        using var http = cloud.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, "push");
        request.Content = new StringContent(
            $$"""{"events":[{"id":"{{Guid.NewGuid()}}","stream":"Sale-1","name":"SaleCompleted","data":{"number":1},"origin":"till-2","emittedAt":"2026-10-15T10:00:00Z","position":1}]}""",
            Encoding.UTF8,
            "application/json"
        );
        request.Headers.Add("X-PulseSharp-Protocol", "1");
        request.Headers.Add("X-PulseSharp-Key", "key-1");

        using var response = await http.SendAsync(request);

        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Contains("may only send its own events", await response.Content.ReadAsStringAsync(), StringComparison.Ordinal);
        Assert.Empty((await cloud.Store.ReadForSync(new SyncQuery(0, null, null, [], 100), None)).Events);
    }

    [Fact]
    public async Task SaysThatItIsOffline()
    {
        await using var cloud = await SyncCloud.Start();
        await using var till = await SyncDevice.Start("till-1", new Network(cloud.CreateHandler()) { Offline = true });

        var status = await till.Sync.SyncNow();

        Assert.False(status.Online);
        Assert.Contains("No network", status.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SendsTheEventsFromWhileItWasOfflineLater()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new Network(cloud.CreateHandler()) { Offline = true };
        await using var till = await SyncDevice.Start("till-1", network);
        await EmitSales(till, 2);
        await till.Sync.SyncNow();
        network.Offline = false;

        var status = await till.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Null(status.LastError);
        Assert.Equal(2, (await EventsIn(cloud)).Count);
    }

    [Fact]
    public async Task SendsALargeBacklogInBatches()
    {
        await using var cloud = await SyncCloud.Start();
        var network = new Network(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network, sync => sync.BatchSize = 50);
        await till.Sync.SyncNow();
        for (var number = 1; number <= 120; number++)
        {
            await till.Pulse.Emit(new SaleCompleted(number));
        }
        var pushesBefore = network.Pushes;

        await till.Sync.SyncNow();

        Assert.Equal(120, (await cloud.Store.ReadForSync(new SyncQuery(0, "till-1", null, [], 1000), None)).Events.Count);
        Assert.Equal(3, network.Pushes - pushesBefore);
    }

    [Fact]
    public async Task RemembersWhatWasSentAcrossRestarts()
    {
        using var database = new TempDatabase();
        await using var cloud = await SyncCloud.Start();
        await using (var before = await SyncDevice.Start("till-1", cloud.CreateHandler(), sqlite: database.ConnectionString))
        {
            await EmitSales(before, 2);
            await before.Sync.SyncNow();
        }
        var network = new Network(cloud.CreateHandler());
        await using var after = await SyncDevice.Start("till-1", network, sqlite: database.ConnectionString);

        var status = await after.Sync.SyncNow();

        Assert.True(status.Online, status.LastError);
        Assert.Equal(0, network.Pushes);
        Assert.Equal(2, (await EventsIn(cloud)).Count);
    }

    [Fact]
    public async Task RefusesAServerWithTheSameNodeName()
    {
        await using var cloud = await SyncCloud.Start(server => server.AllowNode("cloud", "key-1").PushAnyStream());
        await using var device = await SyncDevice.Start("cloud", cloud.CreateHandler());

        var status = await device.Sync.SyncNow();

        Assert.False(status.Online);
        Assert.Contains("both called 'cloud'", status.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SyncsASqliteTillWithAPostgreSqlCloud()
    {
        using var schema = TempSchema.CreateOrSkip();
        using var database = new TempDatabase();
        await using var cloud = await SyncCloud.Start(useStore: pulse => pulse.UsePostgreSql(schema.ConnectionString, schema.Name));
        await using var till = await SyncDevice.Start("till-1", cloud.CreateHandler(), sqlite: database.ConnectionString);
        await till.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await cloud.Pulse.Emit("Product-1", new ProductChanged("A"));

        var status = await till.Sync.SyncNow();

        await Eventually.True(() => cloud.Sales.Count == 1, "the cloud handles the till's sale");
        await Eventually.True(() => till.Products.Count == 1, "the till handles the cloud's product");
        Assert.True(status.Online, status.LastError);
        Assert.Equal(1, cloud.Sales.Single().Number);
    }

    [Fact]
    public void ExplainsThatSyncNeedsAServer()
    {
        var error = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddPulseSharp(pulse =>
        {
            pulse.UseInMemory();
            pulse.UseSync(_ => { });
        }));

        Assert.Contains("server address", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ExplainsThatSyncWasAddedTwice()
    {
        var error = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddPulseSharp(pulse =>
        {
            pulse.UseInMemory();
            pulse.UseSync(sync => (sync.Server, sync.ApiKey) = (new Uri("https://cloud.example.com/pulse/sync"), "key-1"));
            pulse.UseSync(sync => (sync.Server, sync.ApiKey) = (new Uri("https://cloud.example.com/pulse/sync"), "key-1"));
        }));

        Assert.Contains("added twice", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ExplainsThatASyncServerNeedsANode()
    {
        var error = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddPulseSharp(pulse =>
        {
            pulse.UseInMemory();
            pulse.UseSyncServer(_ => { });
        }));

        Assert.Contains("AllowNode", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SyncNowLeavesTheUiThread()
    {
        using var uiThread = new TestUiThread();
        await using var cloud = await SyncCloud.Start();
        var network = new Network(cloud.CreateHandler());
        await using var till = await SyncDevice.Start("till-1", network);
        await till.Sync.SyncNow();

        var finished = await uiThread.FinishesWhenBlockedOn(() => till.Sync.SyncNow());

        Assert.True(finished, "the app froze");
        Assert.False(network.WasUsedOnAUiThread);
    }

    private static async Task<IReadOnlyList<StoredEvent>> EventsIn(SyncCloud cloud)
    {
        return (await cloud.Store.ReadForSync(new SyncQuery(0, null, null, [], 1000), None)).Events;
    }

    private static async Task<IReadOnlyList<StoredEvent>> EventsIn(SyncDevice device)
    {
        return (await device.Store.ReadForSync(new SyncQuery(0, null, null, [], 1000), None)).Events;
    }

    private static async Task<string> Pull(HttpClient http, string key)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, "pull?after=0");
        request.Headers.Add("X-PulseSharp-Protocol", "1");
        request.Headers.Add("X-PulseSharp-Key", key);

        using var response = await http.SendAsync(request);
        response.EnsureSuccessStatusCode();

        return await response.Content.ReadAsStringAsync();
    }

    private sealed class SyncCloud : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ConcurrentQueue<SaleCompleted> _sales;

        private SyncCloud(WebApplication app, ConcurrentQueue<SaleCompleted> sales)
        {
            _app = app;
            _sales = sales;
        }

        public IPulse Pulse => _app.Services.GetRequiredService<IPulse>();

        public IPulseStore Store => _app.Services.GetRequiredService<IPulseStore>();

        public IReadOnlyCollection<SaleCompleted> Sales => _sales;

        public static async Task<SyncCloud> Start(Action<SyncServerOptions>? configure = null, Action<PulseSharpBuilder>? useStore = null)
        {
            var sales = new ConcurrentQueue<SaleCompleted>();
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseTestServer();
            builder.Logging.ClearProviders();

            builder.Services.AddPulseSharp(pulse =>
            {
                (useStore ?? (cloudPulse => cloudPulse.UseInMemory()))(pulse);
                pulse.Node = "cloud";
                pulse.Advanced.PollInterval = TimeSpan.FromMilliseconds(50);

                pulse.On<SaleCompleted>("sales", (sale, _, _) =>
                {
                    sales.Enqueue(sale);

                    return Task.CompletedTask;
                });

                pulse.UseSyncServer(configure ?? (server => server.AllowNode("till-1", "key-1").AllowNode("till-2", "key-2").PushAnyStream()));
            });

            var app = builder.Build();
            app.MapPulseSharpSync();

            await app.StartAsync();

            return new SyncCloud(app, sales);
        }

        public HttpMessageHandler CreateHandler()
        {
            return _app.GetTestServer().CreateHandler();
        }

        public HttpClient CreateClient()
        {
            var client = _app.GetTestServer().CreateClient();
            client.BaseAddress = new Uri("http://localhost/pulse/sync/");

            return client;
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync();
            await _app.DisposeAsync();
        }
    }

    private sealed class SyncDevice : IAsyncDisposable
    {
        private readonly IHost _host;
        private readonly ConcurrentQueue<ProductChanged> _products;

        private SyncDevice(IHost host, ConcurrentQueue<ProductChanged> products)
        {
            _host = host;
            _products = products;
        }

        public IPulse Pulse => _host.Services.GetRequiredService<IPulse>();

        public IPulseSync Sync => _host.Services.GetRequiredService<IPulseSync>();

        public IPulseStore Store => _host.Services.GetRequiredService<IPulseStore>();

        public IReadOnlyCollection<ProductChanged> Products => _products;

        public static async Task<SyncDevice> Start(
            string node,
            HttpMessageHandler handler,
            Action<SyncOptions>? configure = null,
            string? key = null,
            string? sqlite = null
        )
        {
            var products = new ConcurrentQueue<ProductChanged>();
            var builder = Host.CreateApplicationBuilder();
            builder.Logging.ClearProviders();

            builder.Services.AddPulseSharp(pulse =>
            {
                if (sqlite is null)
                {
                    pulse.UseInMemory();
                }
                else
                {
                    pulse.UseSqlite(sqlite);
                }

                pulse.Node = node;
                pulse.Advanced.PollInterval = TimeSpan.FromMilliseconds(50);

                pulse.On<ProductChanged>("products", (product, _, _) =>
                {
                    products.Enqueue(product);

                    return Task.CompletedTask;
                });

                pulse.UseSync(sync =>
                {
                    sync.Server = new Uri("http://localhost/pulse/sync");
                    sync.ApiKey = key ?? (node == "till-2" ? "key-2" : "key-1");
                    sync.HttpHandler = handler;
                    sync.Interval = TimeSpan.FromHours(1);
                    configure?.Invoke(sync);
                });
            });

            var host = builder.Build();
            await host.StartAsync();

            return new SyncDevice(host, products);
        }

        public async ValueTask DisposeAsync()
        {
            await _host.StopAsync();

            _host.Dispose();
        }
    }

    private sealed class Network(HttpMessageHandler server) : DelegatingHandler(server)
    {
        private int _pushes;

        public bool Offline { get; set; }

        public bool WasUsedOnAUiThread { get; private set; }

        public int Pushes => _pushes;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            WasUsedOnAUiThread |= TestUiThread.IsCurrent;

            if (Offline)
            {
                throw new HttpRequestException("No network.");
            }

            if (request.RequestUri!.AbsolutePath.EndsWith("/push", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref _pushes);
            }

            return base.SendAsync(request, cancellationToken);
        }
    }
}
