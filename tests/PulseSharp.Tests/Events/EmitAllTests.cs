using System.Collections.Concurrent;
using Microsoft.Data.Sqlite;
using Npgsql;
using PulseSharp.PostgreSql;
using PulseSharp.Sqlite;
using PulseSharp.Stores;
using PulseSharp.Testing;

namespace PulseSharp.Tests;

public sealed class EmitAllTests
{
    [Fact]
    public async Task SavesTheEventsInOrderAndHandlersReceiveThemInOrder()
    {
        var received = new ConcurrentQueue<int>();
        await using var host = await StartRecorder(received);

        var result = await host.Pulse.EmitAll(new SaleStream("A"), [new SaleCompleted(1), new SaleCompleted(2), new SaleCompleted(3)]);

        await Eventually.True(() => received.Count == 3, "all three events are handled");
        Assert.Equal(3, result.StreamPosition);
        Assert.Equal([1, 2, 3], received);
    }

    [Fact]
    public async Task TheEventsMayBeOfDifferentTypes()
    {
        await using var host = await PulseTestHost.Start(_ => { });

        var result = await host.EmitAll("Sales", new SaleCompleted(1), new SaleRefunded(1), new SaleVoided(2));

        Assert.Equal(3, result.StreamPosition);
        Assert.Equal([typeof(SaleCompleted), typeof(SaleRefunded), typeof(SaleVoided)], host.Events.Select(emitted => emitted.Event.GetType()));
    }

    [Fact]
    public async Task RefusesAnEmptyGroup()
    {
        await using var host = await TestHost.Start(_ => { });

        var error = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.EmitAll(new SaleStream("A"), []));

        Assert.Contains("at least one event", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RefusesAGroupWithANullEvent()
    {
        await using var host = await TestHost.Start(_ => { });

        var error = await Assert.ThrowsAsync<ArgumentException>(() => host.Pulse.EmitAll(new SaleStream("A"), [new SaleCompleted(1), null!]));

        Assert.Contains("position 1", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task SavesNothingOfAGroupWhenTheExpectedVersionDoesNotMatch()
    {
        var received = new ConcurrentQueue<int>();
        await using var host = await StartRecorder(received);
        await host.Pulse.Emit(new SaleStream("A"), new SaleCompleted(1));
        await Eventually.True(() => received.Count == 1, "the first event is handled");

        await Assert.ThrowsAsync<ExpectedVersionMismatchException>(
            () => host.Pulse.EmitAll(new SaleStream("A"), [new SaleCompleted(2), new SaleCompleted(3)], new EmitOptions { ExpectedVersion = ExpectedVersion.NoStream })
        );

        await Eventually.StaysTrue(() => received.Count == 1, "nothing from the refused group is saved");
    }

    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 0)]
    public async Task SqliteSavesAGroupOnlyWhenTheCallersTransactionCommits(bool commit, int savedCount)
    {
        using var database = new TempDatabase();
        var store = new SqliteStore(database.ConnectionString);
        await store.Initialize(CancellationToken.None);
        await using var connection = new SqliteConnection(database.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await store.Append(Group(2), ExpectedVersion.NoStream, transaction, CancellationToken.None);

        await (commit ? transaction.CommitAsync() : transaction.RollbackAsync());

        var saved = await store.ReadStream("Sale-A", 0, 10, CancellationToken.None);
        Assert.Equal(savedCount, saved.Count);
    }

    [Theory]
    [InlineData(true, 3)]
    [InlineData(false, 0)]
    public async Task PostgreSqlSavesAGroupOnlyWhenTheCallersTransactionCommits(bool commit, int savedCount)
    {
        using var schema = TempSchema.CreateOrSkip();
        await using var store = new PostgreSqlStore(schema.ConnectionString, schema.Name);
        await store.Initialize(CancellationToken.None);
        await using var connection = new NpgsqlConnection(schema.ConnectionString);
        await connection.OpenAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        await store.Append(Group(3), ExpectedVersion.NoStream, transaction, CancellationToken.None);

        await (commit ? transaction.CommitAsync() : transaction.RollbackAsync());

        var saved = await store.ReadStream("Sale-A", 0, 10, CancellationToken.None);
        Assert.Equal(savedCount, saved.Count);
    }

    [Fact]
    public async Task FakePulseRecordsEveryEventOfAGroup()
    {
        var pulse = new FakePulse();

        var result = await pulse.EmitAll("Sales", [new SaleCompleted(1), new SaleCompleted(2)], new EmitOptions { ExpectedVersion = ExpectedVersion.NoStream });

        Assert.Equal(2, result.StreamPosition);
        Assert.Equal([1, 2], pulse.AllEmitted<SaleCompleted>("Sales").Select(sale => sale.Number));
    }

    [Fact]
    public async Task FakePulseRecordsNothingOfAGroupWhenTheExpectedVersionDoesNotMatch()
    {
        var pulse = new FakePulse();
        await pulse.Emit("Sales", new SaleCompleted(1));

        await Assert.ThrowsAsync<ExpectedVersionMismatchException>(
            () => pulse.EmitAll("Sales", [new SaleCompleted(2), new SaleCompleted(3)], new EmitOptions { ExpectedVersion = ExpectedVersion.NoStream })
        );

        Assert.Single(pulse.Events);
    }

    [Fact]
    public async Task FakePulseCanMakeEmitAllFail()
    {
        var pulse = new FakePulse { ThrowOnEmit = new TimeoutException() };

        await Assert.ThrowsAsync<TimeoutException>(() => pulse.EmitAll("Sales", [new SaleCompleted(1)]));
    }

    private static Task<TestHost> StartRecorder(ConcurrentQueue<int> received)
    {
        return TestHost.Start(pulse => pulse.On<SaleCompleted>("recorder", (sale, _, _) =>
        {
            received.Enqueue(sale.Number);

            return Task.CompletedTask;
        }));
    }

    private static List<NewEvent> Group(int count)
    {
        return Enumerable
            .Range(1, count)
            .Select(_ => new NewEvent(Guid.NewGuid(), "Sale-A", "SaleCompleted", "{}"u8.ToArray(), "till-1", DateTimeOffset.UtcNow))
            .ToList();
    }
}
