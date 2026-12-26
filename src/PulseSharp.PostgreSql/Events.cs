using System.Data.Common;
using Npgsql;
using NpgsqlTypes;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore
{
    private const int MoveBatchSize = 10_000;
    private const int CleanUpAfterMoved = 20_000;
    private const string EventColumns =
        "global_position, event_id, stream, stream_position, event_name, convert_to(data::text, 'UTF8'), origin, emitted_at, convert_to(metadata::text, 'UTF8')";

    private int _movedSinceCleanUp;

    public async Task<long> Append(
        IReadOnlyList<NewEvent> events,
        ExpectedVersion expectedVersion,
        DbTransaction? transaction,
        CancellationToken cancellationToken
    )
    {
        await EnsureSchema(cancellationToken);

        var stream = events[0].Stream;
        var callerTransaction = transaction is null ? null : RequireNpgsqlTransaction(transaction);

        await using var save = CreateCommand(
            callerTransaction,
            $"""
            WITH raised AS (
                INSERT INTO {_streamsTable} AS known (stream, position)
                SELECT $1, $2
                WHERE $3 IN (0, 1) OR ($3 = 3 AND $4 = 0) OR EXISTS (SELECT 1 FROM {_streamsTable} WHERE stream = $1)
                ON CONFLICT (stream) DO UPDATE SET position = known.position + $2
                    WHERE $3 = 0
                       OR ($3 = 1 AND known.position = 0)
                       OR ($3 = 2 AND known.position > 0)
                       OR ($3 = 3 AND known.position = $4)
                RETURNING position
            ), saved AS (
                INSERT INTO {_incomingTable} (event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata)
                SELECT e.event_id, $1, raised.position - $2 + e.ordinal, e.event_name, convert_from(e.data, 'UTF8')::jsonb, e.origin, e.emitted_at,
                    convert_from(e.metadata, 'UTF8')::jsonb
                FROM raised, unnest($5::uuid[], $6::text[], $7::bytea[], $8::text[], $9::timestamptz[], $10::bytea[])
                    WITH ORDINALITY AS e(event_id, event_name, data, origin, emitted_at, metadata, ordinal)
                ORDER BY e.ordinal
            )
            SELECT position FROM raised;
            """
        );

        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea });

        save.Parameters[0].Value = stream;
        save.Parameters[1].Value = (long)events.Count;
        save.Parameters[2].Value = (int)expectedVersion.Kind;
        save.Parameters[3].Value = expectedVersion.Position;
        save.Parameters[4].Value = events.Select(newEvent => newEvent.EventId).ToArray();
        save.Parameters[5].Value = events.Select(newEvent => newEvent.EventName).ToArray();
        save.Parameters[6].Value = events.Select(newEvent => newEvent.Data).ToArray();
        save.Parameters[7].Value = events.Select(newEvent => newEvent.Origin).ToArray();
        save.Parameters[8].Value = events.Select(newEvent => newEvent.EmittedAt).ToArray();
        save.Parameters[9].Value = events.Select(newEvent => newEvent.Metadata).ToArray();

        var position = await save.ExecuteScalarAsync(cancellationToken);

        if (position is not long last)
        {
            await using var current = CreateCommand(callerTransaction, $"SELECT position FROM {_streamsTable} WHERE stream = $1;");

            current.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            current.Parameters[0].Value = stream;

            var actual = await current.ExecuteScalarAsync(cancellationToken);

            throw new ExpectedVersionMismatchException(stream, expectedVersion, actual as long? ?? 0);
        }

        _incomingEventsMover.EventsSaved(inOpenTransaction: callerTransaction is not null);

        return last;
    }

    public Task<EventPage> ReadAfter(EventQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(
            "event_name = ANY($4)",
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });

                command.Parameters[3].Value = query.EventNames.ToArray();
            },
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
        await WaitUntilSavedEventsAreReadable(cancellationToken);

        await using var command = await CreateCommand($"""
            SELECT {EventColumns}
            FROM {_eventsTable}
            WHERE stream = $1 AND stream_position > $2
            ORDER BY stream_position
            LIMIT $3;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

        command.Parameters[0].Value = stream;
        command.Parameters[1].Value = afterStreamPosition;
        command.Parameters[2].Value = maxCount;

        return await ReadEvents(command, cancellationToken);
    }

    private async Task WaitUntilSavedEventsAreReadable(CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);
        await _incomingEventsMover.WaitUntilMoved(cancellationToken);
    }

    private async Task MoveIncomingEvents(CancellationToken cancellationToken)
    {
        int moved;

        do
        {
            var takeTurn = new NpgsqlBatchCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 0));");

            takeTurn.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            takeTurn.Parameters[0].Value = $"pulsesharp.append.{_schema}";

            var move = new NpgsqlBatchCommand(
                $"""
                WITH moved AS (
                    DELETE FROM {_incomingTable}
                    WHERE sequence <= (SELECT MAX(sequence) FROM (SELECT sequence FROM {_incomingTable} ORDER BY sequence LIMIT {MoveBatchSize}) AS next)
                    RETURNING *
                ), placed AS (
                    INSERT INTO {_eventsTable} (global_position, event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata)
                    SELECT nextval('"{_schema}".event_positions'), event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata
                    FROM (SELECT * FROM moved ORDER BY sequence) AS ordered
                    ON CONFLICT (event_id) DO NOTHING
                )
                SELECT count, CASE WHEN count > 0 THEN pg_notify($1, '')::text END FROM (SELECT count(*)::int FROM moved) AS counted;
                """
            );

            move.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            move.Parameters[0].Value = _notifyChannel;

            await using var batch = _dataSource.CreateBatch();
            batch.BatchCommands.Add(takeTurn);
            batch.BatchCommands.Add(move);

            await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
            await reader.NextResultAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);

            moved = reader.GetInt32(0);
            _movedSinceCleanUp += moved;
        }
        while (moved == MoveBatchSize);

        if (_movedSinceCleanUp >= CleanUpAfterMoved)
        {
            _movedSinceCleanUp = 0;

            await Execute($"VACUUM (TRUNCATE FALSE) {_incomingTable};", _ => { }, cancellationToken);
        }
    }

    private async Task<EventPage> ReadPage(
        string condition,
        Action<NpgsqlBatchCommand> addConditionValues,
        long after,
        int maxCount,
        CancellationToken cancellationToken
    )
    {
        await WaitUntilSavedEventsAreReadable(cancellationToken);

        var findNewest = new NpgsqlBatchCommand($"SELECT COALESCE(MAX(global_position), 0) FROM {_eventsTable};");

        var read = new NpgsqlBatchCommand(
            $"""
            SELECT {EventColumns}
            FROM {_eventsTable}
            WHERE global_position > $1 AND global_position <= $2 AND {condition}
            ORDER BY global_position
            LIMIT $3;
            """
        );

        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

        read.Parameters[0].Value = after;
        read.Parameters[1].Value = after + EventPage.MaxPositionAdvancePerRead;
        read.Parameters[2].Value = maxCount;

        addConditionValues(read);

        await using var batch = _dataSource.CreateBatch();
        batch.BatchCommands.Add(findNewest);
        batch.BatchCommands.Add(read);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        var newest = reader.GetInt64(0);

        await reader.NextResultAsync(cancellationToken);

        var events = await ReadEvents(reader, cancellationToken);

        return EventPage.From(events, after, maxCount, newest);
    }

    private static async Task<IReadOnlyList<StoredEvent>> ReadEvents(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await ReadEvents(reader, cancellationToken);
    }

    private static async Task<IReadOnlyList<StoredEvent>> ReadEvents(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var events = new List<StoredEvent>();

        while (await reader.ReadAsync(cancellationToken))
        {
            events.Add(new StoredEvent(
                GlobalPosition: reader.GetInt64(0),
                EventId: reader.GetGuid(1),
                Stream: reader.GetString(2),
                StreamPosition: reader.GetInt64(3),
                EventName: reader.GetString(4),
                Data: reader.GetFieldValue<byte[]>(5),
                Origin: reader.GetString(6),
                EmittedAt: reader.GetFieldValue<DateTimeOffset>(7),
                Metadata: reader.IsDBNull(8) ? null : reader.GetFieldValue<byte[]>(8)
            ));
        }

        return events;
    }
}
