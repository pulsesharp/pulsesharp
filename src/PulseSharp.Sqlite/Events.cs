using System.Data.Common;
using Microsoft.Data.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Sqlite;

internal sealed partial class SqliteStore
{
    public async Task<long> Append(
        IReadOnlyList<NewEvent> events,
        ExpectedVersion expectedVersion,
        DbTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        if (transaction is not null)
        {
            var callerTransaction = RequireSqliteTransaction(transaction);

            await EnsureSchema(cancellationToken);

            return await AppendInTransaction(callerTransaction.Connection!, callerTransaction, events, expectedVersion, cancellationToken);
        }

        await using var connection = await OpenConnection(cancellationToken);
        await using var own = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);
        var position = await AppendInTransaction(connection, own, events, expectedVersion, cancellationToken);

        await own.CommitAsync(cancellationToken);

        return position;
    }

    public Task<EventPage> ReadAfter(EventQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(
            command => $"event_name IN ({AddList(command, query.EventNames)})",
            query.AfterPosition,
            query.MaxCount,
            cancellationToken
        );
    }

    public async Task<IReadOnlyList<StoredEvent>> ReadStream(
        string stream,
        long afterStreamPosition,
        int maxCount,
        CancellationToken cancellationToken
    )
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT global_position, event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata
            FROM pulsesharp_events
            WHERE stream = $1 AND stream_position > $2
            ORDER BY stream_position
            LIMIT $3;
            """;

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Integer);
        command.Parameters.Add("$3", SqliteType.Integer);

        command.Parameters[0].Value = stream;
        command.Parameters[1].Value = afterStreamPosition;
        command.Parameters[2].Value = maxCount;

        return await ReadEvents(command, cancellationToken);
    }

    private static async Task<long> AppendInTransaction(
        SqliteConnection connection,
        SqliteTransaction transaction,
        IReadOnlyList<NewEvent> events,
        ExpectedVersion expectedVersion,
        CancellationToken cancellationToken
    )
    {
        var stream = events[0].Stream;
        await using var current = connection.CreateCommand();
        current.Transaction = transaction;
        current.CommandText = "SELECT COALESCE(MAX(stream_position), 0) FROM pulsesharp_events WHERE stream = $1;";

        current.Parameters.Add("$1", SqliteType.Text);

        current.Parameters[0].Value = stream;

        var position = (long)(await current.ExecuteScalarAsync(cancellationToken))!;

        if (!expectedVersion.Allows(position))
        {
            throw new ExpectedVersionMismatchException(stream, expectedVersion, position);
        }

        foreach (var newEvent in events)
        {
            position += await InsertEvent(connection, transaction, newEvent, cancellationToken);
        }

        return position;
    }

    private static async Task<int> InsertEvent(
        SqliteConnection connection,
        SqliteTransaction transaction,
        NewEvent newEvent,
        CancellationToken cancellationToken
    )
    {
        await using var insert = connection.CreateCommand();
        insert.Transaction = transaction;

        insert.CommandText = """
            INSERT INTO pulsesharp_events (event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata)
            SELECT $1, $2, COALESCE(MAX(stream_position), 0) + 1, $3, $4, $5, $6, $7
            FROM pulsesharp_events
            WHERE stream = $2
            ON CONFLICT (event_id) DO NOTHING;
            """;

        insert.Parameters.Add("$1", SqliteType.Text);
        insert.Parameters.Add("$2", SqliteType.Text);
        insert.Parameters.Add("$3", SqliteType.Text);
        insert.Parameters.Add("$4", SqliteType.Blob);
        insert.Parameters.Add("$5", SqliteType.Text);
        insert.Parameters.Add("$6", SqliteType.Integer);
        insert.Parameters.Add("$7", SqliteType.Blob);

        insert.Parameters[0].Value = newEvent.EventId.ToString();
        insert.Parameters[1].Value = newEvent.Stream;
        insert.Parameters[2].Value = newEvent.EventName;
        insert.Parameters[3].Value = newEvent.Data;
        insert.Parameters[4].Value = newEvent.Origin;
        insert.Parameters[5].Value = newEvent.EmittedAt.UtcTicks;
        insert.Parameters[6].Value = ValueOrDbNull(newEvent.Metadata);

        return await insert.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<EventPage> ReadPage(Func<SqliteCommand, string> condition, long after, int maxCount, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);

        await using var tail = connection.CreateCommand();
        tail.CommandText = "SELECT COALESCE(MAX(global_position), 0) FROM pulsesharp_events;";

        var newest = (long)(await tail.ExecuteScalarAsync(cancellationToken))!;

        await using var command = connection.CreateCommand();

        command.Parameters.Add("$1", SqliteType.Integer);
        command.Parameters.Add("$2", SqliteType.Integer);
        command.Parameters.Add("$3", SqliteType.Integer);

        command.Parameters[0].Value = after;
        command.Parameters[1].Value = after + EventPage.MaxPositionAdvancePerRead;
        command.Parameters[2].Value = maxCount;

        command.CommandText = $"""
            SELECT global_position, event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata
            FROM pulsesharp_events
            WHERE global_position > $1 AND global_position <= $2 AND {condition(command)}
            ORDER BY global_position
            LIMIT $3;
            """;

        var events = await ReadEvents(command, cancellationToken);

        return EventPage.From(events, after, maxCount, newest);
    }

    private static async Task<IReadOnlyList<StoredEvent>> ReadEvents(SqliteCommand command, CancellationToken cancellationToken)
    {
        var events = new List<StoredEvent>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            events.Add(new StoredEvent(
                GlobalPosition: reader.GetInt64(0),
                EventId: Guid.Parse(reader.GetString(1)),
                Stream: reader.GetString(2),
                StreamPosition: reader.GetInt64(3),
                EventName: reader.GetString(4),
                Data: (byte[])reader.GetValue(5),
                Origin: reader.GetString(6),
                EmittedAt: FromTicks(reader.GetInt64(7)),
                Metadata: reader.IsDBNull(8) ? null : (byte[])reader.GetValue(8)
            ));
        }

        return events;
    }
}
