using Microsoft.Extensions.DependencyInjection;
using PulseSharp.Testing;

namespace PulseSharp.Tests;

public sealed class TestingPackageTests
{
    private static readonly Dictionary<string, string> ByAnna = new() { ["user"] = "anna" };

    [Fact]
    public async Task FakePulseRecordsWhatTheCodeEmitsAndEnqueues()
    {
        var pulse = new FakePulse();
        var checkout = new Checkout(pulse);

        await checkout.Complete(7, 250);

        Assert.Equal(7, pulse.Emitted<SaleCompleted>("Sale-7").Number);
        pulse.Emitted(new SaleRefunded(7));
        pulse.Emitted<SaleRefunded>(refund => refund.Number == 7);
        pulse.NotEmitted<SaleVoided>();
        pulse.Enqueued(new ImportProducts("refund-7.csv"));
        pulse.NotEnqueued<RebuildIndex>();
    }

    [Fact]
    public async Task AllEmittedReturnsEveryMatchWithoutChecking()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sale-1", new SaleCompleted(1));
        await pulse.Emit("Sale-2", new SaleCompleted(2));

        var sales = pulse.AllEmitted<SaleCompleted>();

        Assert.Equal([1, 2], sales.Select(sale => sale.Number));
    }

    [Fact]
    public async Task AllEmittedCanLookInOneStream()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sale-1", new SaleCompleted(1));
        await pulse.Emit("Sale-2", new SaleCompleted(2));

        var sales = pulse.AllEmitted<SaleCompleted>("Sale-2");

        Assert.Equal([2], sales.Select(sale => sale.Number));
    }

    [Fact]
    public async Task EmittedFailsWhenThereAreSeveralMatches()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sale-1", new SaleCompleted(1));
        await pulse.Emit("Sale-2", new SaleCompleted(2));

        Assert.Throws<PulseAssertionException>(() => pulse.Emitted<SaleCompleted>());
    }

    [Fact]
    public async Task FakePulseRecordsWhenAJobRuns()
    {
        var pulse = new FakePulse();

        await pulse.EnqueueIn(new ImportProducts("a.csv"), TimeSpan.FromHours(1));

        Assert.Single(pulse.AllEnqueued<ImportProducts>());
        Assert.NotNull(pulse.Jobs[0].RunAt);
    }

    [Fact]
    public async Task FakePulseChecksExpectedVersions()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Order-1", new SaleCompleted(1));

        await Assert.ThrowsAsync<ExpectedVersionMismatchException>(
            () => pulse.Emit("Order-1", new SaleCompleted(2), new EmitOptions { ExpectedVersion = ExpectedVersion.NoStream })
        );
    }

    [Fact]
    public async Task FakePulseCanMakeEmitFail()
    {
        var pulse = new FakePulse { ThrowOnEmit = new InvalidOperationException("The database is down.") };

        await Assert.ThrowsAsync<InvalidOperationException>(() => pulse.Emit(new SaleCompleted(1)));
    }

    [Fact]
    public async Task FakePulseCanMakeEnqueueFail()
    {
        var pulse = new FakePulse { ThrowOnEnqueue = new InvalidOperationException("The database is down.") };

        await Assert.ThrowsAsync<InvalidOperationException>(() => pulse.Enqueue(new ImportProducts("a.csv")));
    }

    [Fact]
    public async Task ClearForgetsWhatWasRecorded()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sale-1", new SaleCompleted(1));

        pulse.Clear();

        Assert.Empty(pulse.Events);
    }

    [Fact]
    public async Task AFailedCheckWithAConditionShowsWhatWasExpectedAndWhatHappened()
    {
        var pulse = await FakeWithASaleAndAJob();

        var failure = Assert.Throws<PulseAssertionException>(() => pulse.Emitted<SaleCompleted>(sale => sale.Number == 25));

        Assert.Contains("Expected one SaleCompleted where sale => sale.Number == 25, but found none.", failure.Message, StringComparison.Ordinal);
        Assert.Contains("SaleCompleted { Number = 20 } in stream Sale-1", failure.Message, StringComparison.Ordinal);
        Assert.Contains("ImportProducts { File = a.csv }", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedCheckWithAValueShowsTheValue()
    {
        var pulse = await FakeWithASaleAndAJob();

        var failure = Assert.Throws<PulseAssertionException>(() => pulse.Emitted(new SaleCompleted(25)));

        Assert.Contains("Expected one SaleCompleted { Number = 25 }, but found none.", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedCheckForNoJobShowsHowManyThereAre()
    {
        var pulse = await FakeWithASaleAndAJob();

        var failure = Assert.Throws<PulseAssertionException>(() => pulse.NotEnqueued<ImportProducts>());

        Assert.Contains("Expected no ImportProducts job, but found 1.", failure.Message, StringComparison.Ordinal);
    }

    private static async Task<FakePulse> FakeWithASaleAndAJob()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sale-1", new SaleCompleted(20));
        await pulse.Enqueue(new ImportProducts("a.csv"));

        return pulse;
    }

    [Fact]
    public async Task FindsAnEqualObjectOfAClassByItsJson()
    {
        var pulse = new FakePulse();

        await pulse.Emit(new PriceSet { Sku = "tea", Price = 4.2m });

        pulse.Emitted(new PriceSet { Sku = "tea", Price = 4.2m });
    }

    [Fact]
    public async Task DoesNotFindADifferentObjectOfAClass()
    {
        var pulse = new FakePulse();
        await pulse.Emit(new PriceSet { Sku = "tea", Price = 4.2m });

        Assert.Throws<PulseAssertionException>(() => pulse.Emitted(new PriceSet { Sku = "tea", Price = 5m }));
    }

    [Fact]
    public async Task CallsAHandlerWithoutContextOrToken()
    {
        var pulse = new FakePulse();
        var handler = new RefundBigSales(pulse);

        await handler.Handle(new SaleCompleted(300), stream: "Sale-3");

        pulse.Emitted<SaleRefunded>("Sale-3");
        pulse.Enqueued(new ImportProducts("refund-300.csv"));
    }

    [Fact]
    public async Task CallsJobHandlersAndRecordsTheirProgress()
    {
        var context = await new ReportPages().Handle(new RebuildIndex(3), attempt: 2);

        Assert.Equal(("rebuild-index", 2), (context.JobName, context.Attempt));
        Assert.Equal([(1, 3), (2, 3), (3, 3)], context.Progress);
        Assert.Equal((3, 3), context.LastProgress);
    }

    [Fact]
    public async Task TestHostRunsTheRealFlowAndShowsOnlyWhatHappenedAfterGiven()
    {
        await using var pulse = await PulseTestHost.Start(pulse => pulse.AddHandler<SaleCompleted, RefundBigSales>());
        await pulse.Given("Sale-1", new SaleCompleted(500));

        await pulse.Emit("Sale-2", new SaleCompleted(200));
        await pulse.WaitUntilIdle();

        pulse.Emitted(new SaleRefunded(200));
        pulse.Emitted<SaleCompleted>("Sale-2");
        pulse.NotEmitted<SaleCompleted>("Sale-1");
        pulse.Enqueued(new ImportProducts("refund-200.csv"));
        pulse.NothingFailed();
    }

    [Fact]
    public async Task WaitUntilIdleWaitsForSlowHandlersAndJobs()
    {
        var handled = new Counter();
        var imported = new Counter();
        await using var pulse = await PulseTestHost.Start(pulse =>
        {
            pulse.On<SaleCompleted>("slow", async (_, _, cancellationToken) =>
            {
                await Task.Delay(300, cancellationToken);
                handled.Increment();
            });
            pulse.OnJob<ImportProducts>(async (_, _, cancellationToken) =>
            {
                await Task.Delay(300, cancellationToken);
                imported.Increment();
            });
        });

        await pulse.Emit(new SaleCompleted(1));
        await pulse.Enqueue(new ImportProducts("a.csv"));
        await pulse.WaitUntilIdle();

        Assert.Equal((1, 1), (handled.Value, imported.Value));
    }

    [Fact]
    public async Task NothingFailedShowsFailuresThatWouldOtherwiseGoUnnoticed()
    {
        await using var pulse = await PulseTestHost.Start(pulse =>
        {
            pulse.On<SaleCompleted>("printer", (_, _, _) => throw new InvalidOperationException("The printer is out of paper."));
            pulse.OnJob<ImportProducts>((_, _, _) => throw new InvalidOperationException("The file is missing."));
        });
        await pulse.Emit("Sale-1", new SaleCompleted(1));
        await pulse.Enqueue(new ImportProducts("a.csv"));
        await pulse.WaitUntilIdle();

        var failure = Assert.Throws<PulseAssertionException>(pulse.NothingFailed);

        Assert.Contains("Handler 'printer' stopped on stream Sale-1: System.InvalidOperationException: The printer is out of paper.", failure.Message, StringComparison.Ordinal);
        Assert.Contains("The file is missing.", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WaitUntilIdleSaysWhatIsStillBusy()
    {
        await using var pulse = await PulseTestHost.Start(pulse =>
            pulse.On<SaleCompleted>("stuck", (_, _, cancellationToken) => Task.Delay(Timeout.Infinite, cancellationToken)));
        await pulse.Emit("Sale-1", new SaleCompleted(1));

        var busy = await Assert.ThrowsAsync<PulseAssertionException>(() => pulse.WaitUntilIdle(TimeSpan.FromMilliseconds(300)));

        Assert.Contains("Handler 'stuck' has not handled event 1 (SaleCompleted) of stream Sale-1 yet.", busy.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TestHostUsesTheServicesYouRegister()
    {
        await using var pulse = await PulseTestHost.Start(
            pulse => pulse.AddHandler<SaleCompleted, CountSales>(),
            services => services.AddSingleton<Counter>());

        await pulse.Given(new SaleCompleted(1), new SaleCompleted(2));

        Assert.Equal(2, pulse.Services.GetRequiredService<Counter>().Value);
    }

    [Fact]
    public async Task WhatIsGivenDoesNotCountAsEmitted()
    {
        await using var pulse = await PulseTestHost.Start(_ => { });

        await pulse.Given(new SaleCompleted(1));

        pulse.NotEmitted<SaleCompleted>();
    }

    [Fact]
    public async Task TestHostRunsOnAnotherStore()
    {
        using var database = new TempDatabase();
        await using var pulse = await PulseTestHost.Start(pulse =>
        {
            pulse.UseSqlite(database.ConnectionString);
            pulse.AddHandler<SaleCompleted, RefundBigSales>();
        });

        await pulse.Emit("Sale-1", new SaleCompleted(300));
        await pulse.WaitUntilIdle();

        pulse.Emitted<SaleRefunded>();
        pulse.Enqueued<ImportProducts>();
    }

    [Fact]
    public async Task YourOwnChecksAreExtensionMethods()
    {
        var pulse = new FakePulse();

        await pulse.Emit("Sale-1", new SaleCompleted(300));

        pulse.SoldWithNumber(300);
    }

    private sealed class Checkout(IPulse pulse)
    {
        public async Task Complete(int number, int total)
        {
            await pulse.Emit($"Sale-{number}", new SaleCompleted(number));

            if (total > 100)
            {
                await pulse.Emit($"Sale-{number}", new SaleRefunded(number));
                await pulse.Enqueue(new ImportProducts($"refund-{number}.csv"));
            }
        }
    }

    private sealed class PriceSet
    {
        public string Sku { get; init; } = string.Empty;

        public decimal Price { get; init; }
    }

    private sealed class RefundBigSales(IPulse pulse) : IEventHandler<SaleCompleted>
    {
        public async Task Handle(SaleCompleted @event, EventContext context, CancellationToken cancellationToken)
        {
            if (@event.Number > 100)
            {
                await pulse.Emit(context.Stream, new SaleRefunded(@event.Number), cancellationToken);
                await pulse.Enqueue(new ImportProducts($"refund-{@event.Number}.csv"), cancellationToken);
            }
        }
    }

    private sealed class ReportPages : IJobHandler<RebuildIndex>
    {
        public async Task Handle(RebuildIndex job, JobContext context, CancellationToken cancellationToken)
        {
            for (var page = 1; page <= job.Shard; page++)
            {
                await context.Report(page, job.Shard, cancellationToken);
            }
        }
    }

    [Fact]
    public async Task FakePulseRemembersAndChecksMetadata()
    {
        var pulse = new FakePulse();

        await pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ByAnna });

        Assert.Equal(ByAnna, pulse.Events.Single().Options.Metadata);
        await Assert.ThrowsAsync<ArgumentException>(
            () => pulse.Enqueue(new ImportProducts("a.csv"), new EnqueueOptions { Metadata = new Dictionary<string, string> { [""] = "empty key" } })
        );
    }

    [Fact]
    public async Task TestHostShowsTheMetadataOfEventsAndJobs()
    {
        await using var pulse = await PulseTestHost.Start(_ => { });

        await pulse.Emit("Sale-1", new SaleCompleted(1), new EmitOptions { Metadata = ByAnna });
        await pulse.Enqueue(new ImportProducts("a.csv"), new EnqueueOptions { Metadata = ByAnna });

        Assert.Equal(ByAnna, pulse.Events.Single().Options.Metadata);
        Assert.Equal(ByAnna, pulse.Jobs.Single().Options.Metadata);
    }

    [Fact]
    public async Task CallsHandlersWithMetadata()
    {
        var handler = new RememberUser();

        await handler.Handle(new SaleCompleted(1), metadata: ByAnna);
        await handler.Handle(new ImportProducts("a.csv"), metadata: ByAnna);
        await handler.Handle(new SaleCompleted(2));

        Assert.Equal(["anna", "anna", null], handler.Users);
    }

    private sealed class RememberUser : IEventHandler<SaleCompleted>, IJobHandler<ImportProducts>
    {
        public List<string?> Users { get; } = [];

        public Task Handle(SaleCompleted @event, EventContext context, CancellationToken cancellationToken)
        {
            Users.Add(context.Metadata.GetValueOrDefault("user"));

            return Task.CompletedTask;
        }

        public Task Handle(ImportProducts job, JobContext context, CancellationToken cancellationToken)
        {
            Users.Add(context.Metadata.GetValueOrDefault("user"));

            return Task.CompletedTask;
        }
    }

    private sealed class CountSales(Counter counter) : IEventHandler<SaleCompleted>
    {
        public Task Handle(SaleCompleted @event, EventContext context, CancellationToken cancellationToken)
        {
            counter.Increment();

            return Task.CompletedTask;
        }
    }
}

internal static class ShopAssertions
{
    public static SaleCompleted SoldWithNumber(this IRecordedPulse pulse, int number)
    {
        var sale = pulse.Emitted<SaleCompleted>();

        Assert.Equal(number, sale.Number);

        return sale;
    }
}
