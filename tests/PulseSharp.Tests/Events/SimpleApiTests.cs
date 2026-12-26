using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp.Sqlite;
using PulseSharp.Testing;

namespace PulseSharp.Tests;

public sealed class SimpleApiTests
{
    [Fact]
    public async Task UsesTheEventNameAsTheStream()
    {
        await using var host = await PulseTestHost.Start(_ => { });

        await host.Emit(new SaleVoided(1));

        Assert.Equal("sale-voided", Assert.Single(host.Events).Stream);
    }

    [Fact]
    public async Task UsesAPlainStringAsTheStream()
    {
        await using var host = await PulseTestHost.Start(_ => { });

        await host.Emit("Sale-42", new SaleVoided(2));

        Assert.Equal("Sale-42", Assert.Single(host.Events).Stream);
    }

    [Fact]
    public async Task EnqueuesAJobThatRunsAfterAWhile()
    {
        await using var host = await TestHost.Start(_ => { });
        var before = DateTimeOffset.UtcNow;

        var id = await host.Pulse.EnqueueIn(new ImportProducts("a.csv"), TimeSpan.FromHours(1));

        var job = (await host.Control.GetJob(id))!;
        Assert.InRange(job.RunAt, before.AddHours(1), DateTimeOffset.UtcNow.AddHours(1));
    }

    [Fact]
    public async Task EnqueuesAJobThatRunsAtATime()
    {
        await using var host = await TestHost.Start(_ => { });
        var tomorrow = DateTimeOffset.UtcNow.AddDays(1);

        var id = await host.Pulse.EnqueueAt(new ImportProducts("b.csv"), tomorrow);

        var job = (await host.Control.GetJob(id))!;
        Assert.Equal(tomorrow, job.RunAt);
    }

    [Theory]
    [InlineData("")]
    [InlineData("Data Source=")]
    public async Task SqliteAcceptsAFileNameOrAConnectionString(string prefix)
    {
        using var database = new TempDatabase();
        var store = new SqliteStore(prefix + database.FilePath);

        await store.Initialize(CancellationToken.None);

        Assert.True(File.Exists(database.FilePath));
    }

    [Fact]
    public async Task RunsOnSqliteInAnAppHost()
    {
        using var database = new TempDatabase();
        var file = database.FilePath;
        var handled = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddPulseSharp(pulse =>
        {
            pulse.UseSqlite(file);
            pulse.On<SaleCompleted>("receipts", (sale, _, _) =>
            {
                handled.TrySetResult(sale.Number);
                return Task.CompletedTask;
            });
        });
        using var host = builder.Build();
        await host.StartAsync();

        await host.Services.GetRequiredService<IPulse>().Emit(new SaleCompleted(3));

        Assert.Equal(3, await handled.Task.WaitAsync(TimeSpan.FromSeconds(10)));
        await host.StopAsync();
    }
}
