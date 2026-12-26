using System.Collections.Concurrent;
using Npgsql;
using NpgsqlTypes;
using PulseSharp.PostgreSql;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class PostgreSqlAppendTests : IAsyncDisposable
{
    private static readonly CancellationToken None = CancellationToken.None;
    private static readonly HashSet<string> Names = ["SaleCompleted"];
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();
    private readonly PostgreSqlStore _store;

    public PostgreSqlAppendTests()
    {
        _store = new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
    }

    public async ValueTask DisposeAsync()
    {
        await _store.DisposeAsync();

        _schema.Dispose();
    }

    [Fact]
    public async Task ReadersSeeEveryCommittedEventOnceAndInOrderWhileManyWritersCommitAndRollBack()
    {
        await using var other = new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
        await _store.Initialize(None);
        var committed = new ConcurrentBag<Guid>();
        using var written = new CancellationTokenSource();
        var readers = new[] { _store, other }.Select(store => Follow(store, written.Token)).ToList();

        await Parallel.ForEachAsync(Enumerable.Range(0, 20), new ParallelOptions { MaxDegreeOfParallelism = 20 }, async (writer, cancellationToken) =>
        {
            var random = new Random(writer);
            var store = writer % 2 == 0 ? _store : other;
            await using var connection = await Open();
            for (var round = 0; round < 40; round++)
            {
                var events = Enumerable.Range(0, random.Next(1, 4)).Select(_ => NewEvent($"Sale-{random.Next(12)}")).ToList();
                if (random.Next(3) == 0)
                {
                    await store.Append([events[0]], ExpectedVersion.Any, null, None);
                    committed.Add(events[0].EventId);
                    continue;
                }
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
                foreach (var newEvent in events.OrderBy(newEvent => newEvent.Stream, StringComparer.Ordinal))
                {
                    await store.Append([newEvent], ExpectedVersion.Any, transaction, None);
                }
                await Task.Delay(random.Next(8), cancellationToken);
                if (random.Next(4) == 0)
                {
                    await transaction.RollbackAsync(cancellationToken);
                    continue;
                }
                await transaction.CommitAsync(cancellationToken);
                events.ForEach(newEvent => committed.Add(newEvent.EventId));
            }
        });
        await written.CancelAsync();

        foreach (var seen in await Task.WhenAll(readers))
        {
            Assert.Equal(committed.Order(), seen.Select(stored => stored.EventId).Order());
            foreach (var stream in seen.GroupBy(stored => stored.Stream))
            {
                Assert.Equal(Enumerable.Range(1, stream.Count()).Select(position => (long)position), stream.Select(stored => stored.StreamPosition));
            }
        }
    }

    [Fact]
    public async Task AnOpenTransactionDoesNotHoldUpOtherStreams()
    {
        await _store.Initialize(None);
        await using var connection = await Open();
        await using var slow = await connection.BeginTransactionAsync();
        await _store.Append([NewEvent("Sale-Slow")], ExpectedVersion.Any, slow, None);
        var fast = NewEvent("Sale-Fast");

        await _store.Append([fast], ExpectedVersion.Any, null, None).WaitAsync(TimeSpan.FromSeconds(2));

        var page = await _store.ReadAfter(new EventQuery(0, Names, 10), None);
        Assert.Equal([fast.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task AReaderFindsAnEventThatCommitsAfterLaterOnes()
    {
        await _store.Initialize(None);
        await using var connection = await Open();
        await using var slow = await connection.BeginTransactionAsync();
        var late = NewEvent("Sale-Slow");
        await _store.Append([late], ExpectedVersion.Any, slow, None);
        await _store.Append([NewEvent("Sale-Fast")], ExpectedVersion.Any, null, None);
        var before = await _store.ReadAfter(new EventQuery(0, Names, 10), None);
        await slow.CommitAsync();

        var after = await _store.ReadAfter(new EventQuery(before.ReadTo, Names, 10), None);

        Assert.Equal([late.EventId], after.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task AnEventIsHandledSoonAfterTheCallersTransactionCommits()
    {
        var handled = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var host = await TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_schema.ConnectionString, _schema.Name);
            pulse.Advanced.PollInterval = TimeSpan.FromSeconds(30);
            pulse.On<SaleCompleted>("sales", (sale, _, _) =>
            {
                handled.TrySetResult(sale.Number);
                return Task.CompletedTask;
            });
        });
        await using var connection = await Open();
        await using var transaction = await connection.BeginTransactionAsync();
        await host.Pulse.Emit(new SaleStream("A"), new SaleCompleted(7), new EmitOptions { Transaction = transaction });
        await Task.Delay(300);

        await transaction.CommitAsync();

        Assert.Equal(7, await handled.Task.WaitAsync(TimeSpan.FromSeconds(3)));
    }

    [Fact]
    public async Task AnEventThatACrashedAppSavedIsReadByAnotherApp()
    {
        var saved = NewEvent("Sale-A");
        await _store.Initialize(None);
        await using var connection = await Open();
        await using var transaction = await connection.BeginTransactionAsync();
        await using (var crashed = new PostgreSqlStore(_schema.ConnectionString, _schema.Name))
        {
            await crashed.Append([saved], ExpectedVersion.Any, transaction, None);
        }
        await transaction.CommitAsync();

        var page = await _store.ReadAfter(new EventQuery(0, Names, 10), None);

        Assert.Equal([saved.EventId], page.Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task OnlyOneOfManyWritersCreatesAStream()
    {
        var results = await Task.WhenAll(Enumerable.Range(0, 20).Select(async _ =>
        {
            try
            {
                return await _store.Append([NewEvent("Menu")], ExpectedVersion.NoStream, null, None);
            }
            catch (ExpectedVersionMismatchException mismatch)
            {
                return -mismatch.ActualPosition;
            }
        }));

        Assert.Single(results, result => result == 1);
        Assert.Equal(19, results.Count(result => result == -1));
        Assert.Single(await _store.ReadStream("Menu", 0, 10, None));
    }

    [Fact]
    public async Task ASyncedBatchThatIsSentTwiceAtTheSameTimeIsSavedOnce()
    {
        var batch = Enumerable.Range(0, 60).Select(number => NewEvent($"Sale-{number % 7}")).ToList();

        var saved = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => _store.AppendReplicated(batch, None)));

        var page = await _store.ReadAfter(new EventQuery(0, Names, 100), None);
        Assert.Equal(60, saved.Sum());
        Assert.Equal(batch.Select(newEvent => newEvent.EventId).Order(), page.Events.Select(stored => stored.EventId).Order());
        Assert.All(page.Events.GroupBy(stored => stored.Stream), stream => Assert.Equal(stream.Count(), stream.Max(stored => stored.StreamPosition)));
    }

    [Fact]
    public async Task TheSameEventIdInTwoStreamsDoesNotStopTheOthers()
    {
        var twice = NewEvent("Sale-A");
        await Task.WhenAll(Enumerable.Range(0, 10).Select(number => _store.AppendReplicated([twice with { Stream = $"Sale-{number}" }], None)));
        await _store.Append([twice with { Stream = "Sale-Again" }], ExpectedVersion.Any, null, None);
        var next = NewEvent("Sale-B");

        await _store.Append([next], ExpectedVersion.Any, null, None);

        Assert.Equal([twice.EventId, next.EventId], (await _store.ReadAfter(new EventQuery(0, Names, 100), None)).Events.Select(stored => stored.EventId));
    }

    [Fact]
    public async Task AVeryLargeGroupIsMovedCompletely()
    {
        var group = Enumerable.Range(0, 25_000).Select(_ => NewEvent("Import")).ToList();

        var last = await _store.Append(group, ExpectedVersion.Any, null, None);

        var end = await _store.ReadStream("Import", 24_998, 10, None);
        Assert.Equal(25_000, last);
        Assert.Equal([(24_999, 24_999), (25_000, 25_000)], end.Select(stored => (stored.StreamPosition, stored.GlobalPosition)));
    }

    [Fact]
    public async Task AStreamOfAnOlderDatabaseCarriesOnAtItsPosition()
    {
        await using var connection = await Open();
        await CreateOlderDatabaseWithTwoEvents(connection);

        var position = await _store.Append([NewEvent("Sale-A")], ExpectedVersion.Exactly(2), null, None);

        var page = await _store.ReadAfter(new EventQuery(0, Names, 10), None);
        Assert.Equal(3, position);
        Assert.Equal([1, 2, 3], page.Events.Select(stored => stored.GlobalPosition));
    }

    [Fact]
    public async Task AStreamOfAnOlderDatabaseIsNotNew()
    {
        await using var connection = await Open();
        await CreateOlderDatabaseWithTwoEvents(connection);

        var mismatch = await Assert.ThrowsAsync<ExpectedVersionMismatchException>(() => _store.Append([NewEvent("Sale-A")], ExpectedVersion.NoStream, null, None));

        Assert.Equal(2, mismatch.ActualPosition);
    }

    [Fact]
    public async Task AnAppOfAnOlderVersionCanNotSaveAfterTheUpgrade()
    {
        await using var connection = await Open();
        await CreateOlderDatabaseWithTwoEvents(connection);
        await _store.Initialize(None);

        var refused = await Assert.ThrowsAsync<PostgresException>(() => InsertTheOldWay(connection, 3));

        Assert.Equal(PostgresErrorCodes.NotNullViolation, refused.SqlState);
    }

    private static async Task<List<StoredEvent>> Follow(PostgreSqlStore store, CancellationToken written)
    {
        var seen = new List<StoredEvent>();
        long position = 0;

        while (true)
        {
            var last = written.IsCancellationRequested;
            var page = await store.ReadAfter(new EventQuery(position, Names, 50), None);

            seen.AddRange(page.Events);
            position = page.ReadTo;

            if (last && page.Events.Count == 0)
            {
                return seen;
            }
        }
    }

    private async Task CreateOlderDatabaseWithTwoEvents(NpgsqlConnection connection)
    {
        await Execute(connection, $"CREATE SCHEMA \"{_schema.Name}\"; CREATE TABLE \"{_schema.Name}\".schema_versions (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());");

        foreach (var (version, sql) in PostgreSqlTables.Migrations(_schema.Name).Where(migration => migration.Version <= 3))
        {
            await Execute(connection, sql);
            await Execute(connection, $"INSERT INTO \"{_schema.Name}\".schema_versions (version) VALUES ({version});");
        }

        await InsertTheOldWay(connection, 1);
        await InsertTheOldWay(connection, 2);
    }

    private async Task InsertTheOldWay(NpgsqlConnection connection, long streamPosition)
    {
        await using var command = new NpgsqlCommand(
            $"""
            INSERT INTO "{_schema.Name}".events (event_id, stream, stream_position, event_name, data, origin, emitted_at)
            VALUES (gen_random_uuid(), 'Sale-A', $1, 'SaleCompleted', '{"{}"}', 'till-1', now());
            """,
            connection
        );

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });

        command.Parameters[0].Value = streamPosition;

        await command.ExecuteNonQueryAsync();
    }

    private async Task<NpgsqlConnection> Open()
    {
        var connection = new NpgsqlConnection(_schema.ConnectionString);
        await connection.OpenAsync();

        return connection;
    }

    private static async Task Execute(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);

        await command.ExecuteNonQueryAsync();
    }

    private static NewEvent NewEvent(string stream)
    {
        return new NewEvent(Guid.NewGuid(), stream, "SaleCompleted", "{}"u8.ToArray(), "till-1", DateTimeOffset.UtcNow);
    }
}
