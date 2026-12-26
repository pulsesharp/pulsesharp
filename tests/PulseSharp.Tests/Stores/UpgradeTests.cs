using System.Collections.Concurrent;
using PulseSharp.PostgreSql;
using PulseSharp.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public abstract class UpgradeTests : IDisposable
{
    protected abstract IReadOnlyList<string> OldAppStore { get; }

    protected abstract void UseSameStore(PulseSharpBuilder pulse);

    private protected abstract IPulseStore OpenStore();

    public virtual void Dispose()
    {
        GC.SuppressFinalize(this);
    }

    [Fact]
    public async Task AStreamOfAnOlderVersionCarriesOnAndOldEventsAreNotHandledAgain()
    {
        var recorded = new ConcurrentQueue<int>();
        await RunOldApp();
        await using var host = await StartNewApp(pulse => pulse.On<SaleCompleted>("recorder", (sale, _, _) =>
        {
            recorded.Enqueue(sale.Number);
            return Task.CompletedTask;
        }));

        var next = await host.Pulse.Emit(new SaleStream("A"), new SaleCompleted(4));

        await Eventually.True(() => recorded.Contains(4), "the recorder handles the new sale");
        await Eventually.StaysTrue(() => recorded.Count == 1, "the recorder does not handle the old sales again");
        Assert.Equal(4, next.StreamPosition);
    }

    [Fact]
    public async Task AStreamThatStoppedInAnOlderVersionIsStillStopped()
    {
        await RunOldApp();
        await using var host = await StartNewApp(pulse => pulse.On<SaleCompleted>("printer", (_, _, _) => Task.CompletedTask));

        var cursors = await host.Control.GetCursors("printer");

        var printer = Assert.Single(cursors);
        Assert.Equal(CursorState.Failed, printer.State);
        Assert.Contains("out of paper", printer.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AStreamThatStoppedInAnOlderVersionCanBeRetried()
    {
        var printed = new ConcurrentQueue<int>();
        await RunOldApp();
        await using var host = await StartNewApp(pulse => pulse.On<SaleCompleted>("printer", (sale, _, _) =>
        {
            printed.Enqueue(sale.Number);
            return Task.CompletedTask;
        }));

        await host.Control.RetryFailed("printer");

        await Eventually.True(() => printed.Distinct().Count() == 3, "the printer handles every old sale");
        Assert.Equal([1, 2, 3], printed.Distinct());
    }

    [Fact]
    public async Task AJobOfAnOlderVersionRuns()
    {
        var imported = new ConcurrentQueue<string>();
        await RunOldApp();

        await using var host = await StartNewApp(pulse => pulse.OnJob<ImportProducts>((job, _, _) =>
        {
            imported.Enqueue(job.File);
            return Task.CompletedTask;
        }));

        await Eventually.True(() => imported.Count == 1, "the waiting job runs");
        Assert.Equal(["prices.csv"], imported);
    }

    [Fact]
    public async Task ADatabaseOfAnOlderVersionCanSync()
    {
        await RunOldApp();

        var position = await OpenStore().LoadSyncPosition("server", SyncDirection.Push, CancellationToken.None);

        Assert.Equal(0, position);
    }

    private Task<TestHost> StartNewApp(Action<PulseSharpBuilder> configure)
    {
        return TestHost.Start(pulse =>
        {
            UseSameStore(pulse);
            configure(pulse);
        });
    }

    private async Task RunOldApp()
    {
        using var app = TestApps.Start("PulseSharp.OldVersionApp", OldAppStore);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var output = await app.StandardOutput.ReadToEndAsync(timeout.Token);

        await app.WaitForExitAsync(timeout.Token);

        Assert.True(app.ExitCode == 0, $"The old app failed: {output}");
    }
}

public sealed class SqliteUpgradeTests : UpgradeTests
{
    private readonly TempDatabase _database = new();

    protected override IReadOnlyList<string> OldAppStore => ["sqlite", _database.ConnectionString];

    protected override void UseSameStore(PulseSharpBuilder pulse)
    {
        pulse.UseSqlite(_database.ConnectionString);
    }

    private protected override IPulseStore OpenStore()
    {
        return new SqliteStore(_database.ConnectionString);
    }

    public override void Dispose()
    {
        _database.Dispose();
        base.Dispose();
    }
}

public sealed class PostgreSqlUpgradeTests : UpgradeTests
{
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    protected override IReadOnlyList<string> OldAppStore => ["postgres", _schema.ConnectionString, _schema.Name];

    protected override void UseSameStore(PulseSharpBuilder pulse)
    {
        pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);
    }

    private protected override IPulseStore OpenStore()
    {
        return new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
    }

    public override void Dispose()
    {
        _schema.Dispose();
        base.Dispose();
    }
}
