using System.Collections.Concurrent;

namespace PulseSharp.Tests;

public sealed class PostgreSqlZeroCharacterTests : IDisposable
{
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    public void Dispose()
    {
        _schema.Dispose();
    }

    [Fact]
    public async Task AHandlerErrorWithAZeroCharacterStopsOnlyItsStream()
    {
        var handled = new ConcurrentQueue<int>();
        await using var host = await Start(pulse => pulse.On<SaleCompleted>("sales", (sale, _, _) =>
        {
            if (sale.Number == 1)
            {
                throw new InvalidOperationException("The printer said a\0b.");
            }

            handled.Enqueue(sale.Number);

            return Task.CompletedTask;
        }));

        await host.Pulse.Emit("Sale-1", new SaleCompleted(1));
        await host.Pulse.Emit("Sale-2", new SaleCompleted(2));

        await Eventually.True(() => host.Control.GetCursors(state: CursorState.Failed).Result.Count == 1, "the failed stream is saved as stopped");
        await Eventually.True(() => handled.Contains(2), "the other stream goes on");
        var stopped = Assert.Single(await host.Control.GetCursors(state: CursorState.Failed));
        Assert.Contains("The printer said a", stopped.LastError, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AJobErrorWithAZeroCharacterIsSaved()
    {
        await using var host = await Start(pulse => pulse.OnJob<ImportProducts>((_, _, _) => throw new InvalidOperationException("The file said a\0b.")));

        var id = await host.Pulse.Enqueue(new ImportProducts("prices.csv"));

        await Eventually.True(() => host.Control.GetJob(id).Result!.State == JobState.Failed, "the job is saved as failed");
        Assert.Contains("The file said a", (await host.Control.GetJob(id))!.LastError, StringComparison.Ordinal);
    }

    private Task<TestHost> Start(Action<PulseSharpBuilder> configure)
    {
        return TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);
            pulse.MaxAttempts = 1;
            configure(pulse);
        });
    }
}
