using System.Collections.Concurrent;
using Npgsql;

namespace PulseSharp.LongRun;

internal sealed class Traffic(IPulse pulse, TestDatabase database, int documentsPerSecond, Action<string> onError)
{
    public const int EventsPerDocument = 3;

    private const int MaxDocumentsAtOnce = 500;
    private static readonly string Text = new('x', 200);

    private readonly SemaphoreSlim _freePlaces = new(MaxDocumentsAtOnce);
    private long _savedEvents;
    private long _failedTries;

    public ConcurrentDictionary<string, long> Positions { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, bool> Uncertain { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<Guid, bool> Invoices { get; } = new();

    public long SavedEvents => Interlocked.Read(ref _savedEvents);

    public long FailedTries => Interlocked.Read(ref _failedTries);

    public async Task Run(CancellationToken stop)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1.0 / documentsPerSecond));

        while (!stop.IsCancellationRequested)
        {
            await _freePlaces.WaitAsync(CancellationToken.None);

            _ = Task.Run(WriteNextDocument, CancellationToken.None);

            await timer.WaitForNextTickAsync(CancellationToken.None);
        }

        for (var place = 0; place < MaxDocumentsAtOnce; place++)
        {
            await _freePlaces.WaitAsync(CancellationToken.None);
        }
    }

    public Task Flood(int events)
    {
        return Parallel.ForEachAsync(
            Enumerable.Range(0, events / EventsPerDocument),
            new ParallelOptions { MaxDegreeOfParallelism = 8 },
            async (_, _) => await SaveAllAtOnce(NewStream())
        );
    }

    public async Task SaveAndWait(NpgsqlTransaction transaction, TimeSpan time)
    {
        var stream = NewStream();
        var result = await pulse.EmitAll(stream, NewDocument(), new EmitOptions { Transaction = transaction });

        await Task.Delay(time);

        Positions[stream] = result.StreamPosition;
        Interlocked.Add(ref _savedEvents, EventsPerDocument);
    }

    private static string NewStream()
    {
        return $"Document-{Guid.NewGuid():N}";
    }

    private async Task WriteNextDocument()
    {
        try
        {
            await WriteDocument();
        }
        catch (Exception exception)
        {
            onError($"app: {exception}".ReplaceLineEndings(" "));
        }
        finally
        {
            _freePlaces.Release();
        }
    }

    private async Task WriteDocument()
    {
        var stream = NewStream();

        await (Random.Shared.Next(10) switch
        {
            0 => SaveAllAtOnce(stream),
            1 => SaveInOwnTransaction(stream),
            _ => SaveOneByOne(stream)
        });

        if (Random.Shared.Next(3) == 0)
        {
            await EnqueueInvoice();
        }
    }

    private async Task SaveOneByOne(string stream)
    {
        foreach (var documentEvent in NewDocument())
        {
            await Save(stream, 1, () => pulse.EmitAll(stream, [documentEvent]));
            await Task.Delay(Random.Shared.Next(2_000));
        }
    }

    private Task SaveAllAtOnce(string stream)
    {
        return Save(stream, EventsPerDocument, () => pulse.EmitAll(stream, NewDocument()));
    }

    private async Task SaveInOwnTransaction(string stream)
    {
        if (Random.Shared.Next(3) == 0)
        {
            await TryAndRollBack(stream);
        }

        await Save(stream, EventsPerDocument, async () =>
        {
            await using var connection = await database.Connections.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            var result = await pulse.EmitAll(stream, NewDocument(), new EmitOptions { Transaction = transaction });

            await transaction.CommitAsync();

            return result;
        });
    }

    private async Task TryAndRollBack(string stream)
    {
        try
        {
            await using var connection = await database.Connections.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();

            await pulse.EmitAll(stream, NewDocument(), new EmitOptions { Transaction = transaction });
            await transaction.RollbackAsync();
        }
        catch (Exception exception) when (IsOutage(exception))
        {
            Interlocked.Increment(ref _failedTries);
        }
    }

    private async Task Save(string stream, int events, Func<Task<EmitResult>> save)
    {
        var result = await TryUntilItWorks(save, () => Uncertain[stream] = true);

        Positions[stream] = result.StreamPosition;
        Interlocked.Add(ref _savedEvents, events);
    }

    private async Task EnqueueInvoice()
    {
        var invoiceId = Guid.NewGuid();

        await TryUntilItWorks(() => pulse.Enqueue(new SendInvoice(invoiceId)));

        Invoices[invoiceId] = true;
    }

    private async Task<T> TryUntilItWorks<T>(Func<Task<T>> action, Action? onFailure = null)
    {
        while (true)
        {
            try
            {
                return await action();
            }
            catch (Exception exception) when (IsOutage(exception))
            {
                Interlocked.Increment(ref _failedTries);
                onFailure?.Invoke();

                await Task.Delay(Random.Shared.Next(2_000, 6_000));
            }
        }
    }

    private static bool IsOutage(Exception exception)
    {
        return exception is NpgsqlException or TimeoutException or IOException or ObjectDisposedException;
    }

    private static IReadOnlyList<object> NewDocument()
    {
        return [new DocumentCreated(Text), new DocumentPaid(12.50m), new DocumentShipped(Text)];
    }
}
