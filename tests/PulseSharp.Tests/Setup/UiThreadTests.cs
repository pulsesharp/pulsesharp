using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp.PostgreSql;
using PulseSharp.Stores;
using PulseSharp.Sync;
using PulseSharp.Testing;
using PulseSharp.Testing.InMemory;

namespace PulseSharp.Tests;

public sealed class UiThreadTests : IDisposable
{
    private readonly TestUiThread _uiThread = new();

    public void Dispose()
    {
        _uiThread.Dispose();
    }

    public static TheoryData<string> MethodsOf(Type type)
    {
        return new TheoryData<string>(type.GetMethods().Where(ReturnsATask).Select(method => method.ToString()!));
    }

    [Theory]
    [MemberData(nameof(MethodsOf), typeof(IPulse))]
    public async Task PulseLeavesTheUiThread(string method)
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        await using var host = await StartWithAStoppedStream(store);

        var finished = await _uiThread.FinishesWhenBlockedOn(() => CallAndIgnoreFailure(host.Pulse, method));

        Assert.True(finished, "the app froze");
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Theory]
    [MemberData(nameof(MethodsOf), typeof(IPulseControl))]
    public async Task ControlLeavesTheUiThread(string method)
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        await using var host = await StartWithAStoppedStream(store);

        var finished = await _uiThread.FinishesWhenBlockedOn(() => CallAndIgnoreFailure(host.Control, method));

        Assert.True(finished, "the app froze");
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Fact]
    public async Task AnAppStartedOnTheUiThreadWorksInTheBackground()
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        var handledOnTheUiThread = new Flag();
        var handled = new Flag();
        using var host = BuildApp(store, () => (TestUiThread.IsCurrent ? handledOnTheUiThread : handled).Set());

        var finished = await _uiThread.FinishesWhenBlockedOn(() => host.StartAsync());

        await host.Services.GetRequiredService<IPulse>().Emit("Sale-1", new SaleCompleted(1));
        await Eventually.True(() => handled.IsSet, "the event is handled in the background");
        await host.StopAsync();
        Assert.True(finished, "the app froze");
        Assert.False(handledOnTheUiThread.IsSet);
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Fact]
    public async Task AnAppThatBlocksItsUiThreadDoesNotFreezeOnPostgreSql()
    {
        using var schema = TempSchema.CreateOrSkip();
        await using var host = await TestHost.Start(pulse => pulse.UsePostgreSql(schema.ConnectionString, schema.Name));

        var finished = await _uiThread.FinishesWhenBlockedOn(() => host.Pulse.Emit("Sale-1", new SaleCompleted(1)));

        Assert.True(finished, "the app froze");
    }

    [Fact]
    public async Task TheTestHostStartsWithoutTheUiThread()
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());

        var finished = await _uiThread.FinishesWhenBlockedOn(() => PulseTestHost.Start(pulse => pulse.UseStore(store)));

        Assert.True(finished, "the test froze");
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Fact]
    public async Task TheTestHostSetsUpEventsWithoutTheUiThread()
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        await using var pulse = await PulseTestHost.Start(pulse => pulse.UseStore(store));

        var finished = await _uiThread.FinishesWhenBlockedOn(() => pulse.Given("Sale-1", new SaleCompleted(1)));

        Assert.True(finished, "the test froze");
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Fact]
    public async Task TheTestHostWaitsWithoutTheUiThread()
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        await using var pulse = await PulseTestHost.Start(pulse => pulse.UseStore(store));

        var finished = await _uiThread.FinishesWhenBlockedOn(() => pulse.WaitUntilIdle());

        Assert.True(finished, "the test froze");
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    [Fact]
    public async Task TheTestHostStopsWithoutTheUiThread()
    {
        var pulse = await PulseTestHost.Start(pulse => pulse.On<SaleCompleted>("sales", (_, _, _) => Task.CompletedTask));

        var finished = await _uiThread.FinishesWhenBlockedOn(() => pulse.DisposeAsync().AsTask());

        Assert.True(finished, "the test froze");
    }

    [Fact]
    public async Task APostgreSqlStoreStopsWithoutTheUiThread()
    {
        using var schema = TempSchema.CreateOrSkip();
        var store = new PostgreSqlStore(schema.ConnectionString, schema.Name);
        await store.Append([new NewEvent(Guid.NewGuid(), "Sale-1", "SaleCompleted", "{}"u8.ToArray(), "till-1", DateTimeOffset.UtcNow)], ExpectedVersion.Any, null, CancellationToken.None);

        var finished = await _uiThread.FinishesWhenBlockedOn(() => store.DisposeAsync().AsTask());

        Assert.True(finished, "the app froze");
    }

    [Fact]
    public async Task SyncWorksInTheBackgroundWhenItIsStartedOnTheUiThread()
    {
        var (store, probe) = StoreProbe.Around(new InMemoryStore());
        await store.Initialize(CancellationToken.None);
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddPulseSharp(pulse =>
        {
            pulse.UseStore(store);
            pulse.UseSync(sync =>
            {
                sync.Server = new Uri("http://localhost:1/pulse/sync");
                sync.HttpHandler = new NoNetwork();
                sync.Interval = TimeSpan.FromMilliseconds(20);
            });
        });
        using var host = builder.Build();
        var sync = (IHostedService)host.Services.GetRequiredService<IPulseSync>();

        await _uiThread.FinishesWhenBlockedOn(() => sync.StartAsync(CancellationToken.None));

        await host.Services.GetRequiredService<IPulse>().Emit("Sale-1", new SaleCompleted(1));
        await Eventually.True(() => host.Services.GetRequiredService<IPulseSync>().Status.Waiting == 1, "sync has seen the event");
        await sync.StopAsync(CancellationToken.None);
        Assert.Empty(probe.CallsOnTheUiThread);
    }

    private static IHost BuildApp(IPulseStore store, Action onSale)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();

        builder.Services.AddPulseSharp(pulse =>
        {
            pulse.UseStore(store);

            pulse.On<SaleCompleted>("sales", (_, _, _) =>
            {
                onSale();

                return Task.CompletedTask;
            });
        });

        return builder.Build();
    }

    private static async Task<TestHost> StartWithAStoppedStream(IPulseStore store)
    {
        var host = await TestHost.Start(pulse =>
        {
            pulse.UseStore(store);
            pulse.MaxAttempts = 1;
            pulse.On<SaleCompleted>("sales", (_, _, _) => throw new InvalidOperationException("Not yet."));
        });

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));

        await Eventually.True(() => host.Control.GetCursors(state: CursorState.Failed).Result.Count == 1, "the stream stops");

        return host;
    }

    private static bool ReturnsATask(MethodInfo method)
    {
        return typeof(Task).IsAssignableFrom(method.ReturnType);
    }

    private static Task CallAndIgnoreFailure<T>(T target, string method)
        where T : class
    {
        var toCall = typeof(T).GetMethods().Single(candidate => candidate.ToString() == method);

        if (toCall.IsGenericMethodDefinition)
        {
            toCall = toCall.MakeGenericMethod(toCall.Name == nameof(IPulse.Enqueue) ? typeof(ImportProducts) : typeof(SaleCompleted));
        }

        var call = (Task)toCall.Invoke(target, toCall.GetParameters().Select(ArgumentFor).ToArray())!;

        return call.ContinueWith(_ => { }, TaskScheduler.Default);
    }

    private static object? ArgumentFor(ParameterInfo parameter)
    {
        return parameter.Name switch
        {
            "stream" when parameter.ParameterType == typeof(StreamName) => StreamName.From("Sale-2"),
            "stream" => "Sale-1",
            "event" => new SaleCompleted(2),
            "events" => new object[] { new SaleCompleted(2) },
            "job" => new ImportProducts("a.csv"),
            "options" => Activator.CreateInstance(parameter.ParameterType),
            "handlerName" => "sales",
            "jobId" => Guid.NewGuid(),
            "limit" => 10,
            "state" or "cancellationToken" => null,
            _ => throw new InvalidOperationException($"Say here what to pass for '{parameter.Name}'.")
        };
    }

    private sealed class NoNetwork : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            throw new HttpRequestException("There is no network (on purpose).");
        }
    }
}
