using Npgsql;
using PulseSharp.PostgreSql;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class PostgreSqlNotifyTests : IDisposable
{
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(5);
    private static readonly CancellationToken None = CancellationToken.None;
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    public void Dispose()
    {
        _schema.Dispose();
    }

    [Fact]
    public async Task AnEmittedEventWakesTheOtherInstances()
    {
        await using var listener = await Listener.Start(_schema);

        await listener.Writer.Append([NewEvent()], ExpectedVersion.Any, null, None);

        Assert.True(await listener.WakesUpWithin(Soon));
    }

    [Fact]
    public async Task ASyncedEventWakesTheOtherInstances()
    {
        await using var listener = await Listener.Start(_schema);

        await listener.Writer.AppendReplicated([NewEvent()], None);

        Assert.True(await listener.WakesUpWithin(Soon));
    }

    [Fact]
    public async Task AnEnqueuedJobWakesTheOtherInstances()
    {
        await using var listener = await Listener.Start(_schema);

        await listener.Writer.AddJob(new NewJob(Guid.NewGuid(), "ImportProducts", "{}"u8.ToArray(), DateTimeOffset.UtcNow, DateTimeOffset.UtcNow), null, None);

        Assert.True(await listener.WakesUpWithin(Soon));
    }

    [Fact]
    public async Task AControlChangeWakesTheOtherInstances()
    {
        await using var listener = await Listener.Start(_schema);

        await listener.Writer.ChangeCursor(new HandlerCursor("receipts", "Sale-1", 0, CursorState.CatchingUp, 0, null, null), None);

        Assert.True(await listener.WakesUpWithin(Soon));
    }

    [Fact]
    public async Task AReleasedHandlerWakesTheOtherInstances()
    {
        await using var listener = await Listener.Start(_schema);
        await listener.Writer.LeaseHandler("receipts", "worker-a", DateTimeOffset.UtcNow, TimeSpan.FromMinutes(1), None);

        await listener.Writer.ReleaseHandler("receipts", "worker-a", None);

        Assert.True(await listener.WakesUpWithin(Soon));
    }

    [Fact]
    public async Task ARolledBackEventWakesNobody()
    {
        await using var listener = await Listener.Start(_schema);
        await using var connection = new NpgsqlConnection(_schema.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await listener.Writer.Append([NewEvent()], ExpectedVersion.Any, transaction, None);

        await transaction.RollbackAsync();

        Assert.False(await listener.WakesUpWithin(TimeSpan.FromMilliseconds(500)));
    }

    [Fact]
    public async Task AnotherInstanceStartsNewWorkAtOnceInsteadOfAtTheNextPoll()
    {
        var handled = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var imported = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);
            pulse.Advanced.PollInterval = TimeSpan.FromSeconds(30);
            pulse.On<SaleCompleted>("sales", (sale, _, _) =>
            {
                handled.TrySetResult(sale.Number);
                return Task.CompletedTask;
            });
            pulse.OnJob<ImportProducts>((job, _, _) =>
            {
                imported.TrySetResult(job.File);
                return Task.CompletedTask;
            });
        });
        await using var web = await TestHost.Start(pulse => pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name));

        await web.Pulse.Emit(new SaleCompleted(7));
        await web.Pulse.Enqueue(new ImportProducts("prices.csv"));

        Assert.Equal(7, await handled.Task.WaitAsync(Soon));
        Assert.Equal("prices.csv", await imported.Task.WaitAsync(Soon));
    }

    private static NewEvent NewEvent()
    {
        return new NewEvent(Guid.NewGuid(), "Sale-1", "SaleCompleted", "{}"u8.ToArray(), "web", DateTimeOffset.UtcNow);
    }

    private sealed class Listener : IAsyncDisposable
    {
        private readonly PostgreSqlStore _store;
        private readonly SemaphoreSlim _signals = new(0);
        private readonly CancellationTokenSource _stop = new();
        private readonly Task _listening;

        private Listener(TempSchema schema)
        {
            _store = new PostgreSqlStore(schema.ConnectionString, schema.Name);
            Writer = new PostgreSqlStore(schema.ConnectionString, schema.Name);
            _listening = _store.ListenForChanges(() => _signals.Release(), _stop.Token);
        }

        public PostgreSqlStore Writer { get; }

        public static async Task<Listener> Start(TempSchema schema)
        {
            var listener = new Listener(schema);
            await listener.Writer.Initialize(None);

            Assert.True(await listener.WakesUpWithin(Soon), "the listener is ready");

            return listener;
        }

        public Task<bool> WakesUpWithin(TimeSpan time)
        {
            return _signals.WaitAsync(time);
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await _listening.WaitAsync(Soon);
            await _store.DisposeAsync();
            await Writer.DisposeAsync();

            _stop.Dispose();
        }
    }
}
