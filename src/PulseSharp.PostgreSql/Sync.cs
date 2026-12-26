using Npgsql;
using NpgsqlTypes;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore
{
    public async Task<int> AppendReplicated(IReadOnlyList<NewEvent> events, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        var addStreams = new NpgsqlBatchCommand(
            $"""
            INSERT INTO {_streamsTable} AS known (stream, position)
            SELECT name, 0 FROM (SELECT DISTINCT unnest($1::text[]) AS name) AS named ORDER BY name
            ON CONFLICT (stream) DO UPDATE SET position = known.position;
            """
        );

        addStreams.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });

        addStreams.Parameters[0].Value = events.Select(newEvent => newEvent.Stream).ToArray();

        var save = new NpgsqlBatchCommand(
            $"""
            WITH had AS MATERIALIZED (
                SELECT event_id FROM {_eventsTable} WHERE event_id = ANY($1)
                UNION ALL
                SELECT event_id FROM {_incomingTable} WHERE event_id = ANY($1)
            ), unknown AS (
                SELECT DISTINCT ON (event_id) *
                FROM unnest($1::uuid[], $2::text[], $3::text[], $4::bytea[], $5::text[], $6::timestamptz[], $7::bytea[])
                    WITH ORDINALITY AS e(event_id, stream, event_name, data, origin, emitted_at, metadata, ordinal)
                WHERE event_id NOT IN (SELECT event_id FROM had)
                ORDER BY event_id, ordinal
            ), placed AS (
                SELECT unknown.*, known.position + row_number() OVER (PARTITION BY stream ORDER BY ordinal) AS stream_position
                FROM unknown JOIN {_streamsTable} AS known USING (stream)
            ), raised AS (
                UPDATE {_streamsTable} AS known SET position = last.position
                FROM (SELECT stream, MAX(stream_position) AS position FROM placed GROUP BY stream) AS last
                WHERE known.stream = last.stream
            ), saved AS (
                INSERT INTO {_incomingTable} (event_id, stream, stream_position, event_name, data, origin, emitted_at, metadata)
                SELECT event_id, stream, stream_position, event_name, convert_from(data, 'UTF8')::jsonb, origin, emitted_at, convert_from(metadata, 'UTF8')::jsonb
                FROM placed
                ORDER BY ordinal
            )
            SELECT count(*)::int FROM placed;
            """
        );

        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea });

        save.Parameters[0].Value = events.Select(newEvent => newEvent.EventId).ToArray();
        save.Parameters[1].Value = events.Select(newEvent => newEvent.Stream).ToArray();
        save.Parameters[2].Value = events.Select(newEvent => newEvent.EventName).ToArray();
        save.Parameters[3].Value = events.Select(newEvent => newEvent.Data).ToArray();
        save.Parameters[4].Value = events.Select(newEvent => newEvent.Origin).ToArray();
        save.Parameters[5].Value = events.Select(newEvent => newEvent.EmittedAt).ToArray();
        save.Parameters[6].Value = events.Select(newEvent => newEvent.Metadata).ToArray();

        await using var batch = _dataSource.CreateBatch();
        batch.BatchCommands.Add(addStreams);
        batch.BatchCommands.Add(save);

        var saved = (int)(await batch.ExecuteScalarAsync(cancellationToken))!;

        _incomingEventsMover.EventsSaved(inOpenTransaction: false);

        return saved;
    }

    public Task<EventPage> ReadForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(
            """
            ($4::text IS NULL OR origin = $4::text)
              AND ($5::text IS NULL OR origin <> $5::text)
              AND (cardinality($6::text[]) = 0 OR EXISTS (SELECT 1 FROM unnest($6::text[]) AS prefix WHERE starts_with(stream, prefix)))
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });

                command.Parameters[3].Value = ValueOrDbNull(query.Origin);
                command.Parameters[4].Value = ValueOrDbNull(query.ExceptOrigin);
                command.Parameters[5].Value = query.StreamPrefixes.ToArray();
            },
            query.AfterPosition,
            query.MaxCount,
            cancellationToken
        );
    }

    public async Task<int> CountForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        await WaitUntilSavedEventsAreReadable(cancellationToken);

        await using var command = await CreateCommand($"""
            SELECT count(*) FROM (
                SELECT 1 FROM {_eventsTable}
                WHERE global_position > $1
                  AND ($2::text IS NULL OR origin = $2::text)
                  AND ($3::text IS NULL OR origin <> $3::text)
                  AND (cardinality($4::text[]) = 0 OR EXISTS (SELECT 1 FROM unnest($4::text[]) AS prefix WHERE left(stream, length(prefix)) = prefix))
                LIMIT $5
            ) AS counted;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

        command.Parameters[0].Value = query.AfterPosition;
        command.Parameters[1].Value = ValueOrDbNull(query.Origin);
        command.Parameters[2].Value = ValueOrDbNull(query.ExceptOrigin);
        command.Parameters[3].Value = query.StreamPrefixes.ToArray();
        command.Parameters[4].Value = query.MaxCount;

        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async Task<long> LoadSyncPosition(string remote, SyncDirection direction, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand(
            $"SELECT position FROM \"{_schema}\".sync_positions WHERE remote = $1 AND direction = $2;",
            cancellationToken
        );

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint });

        command.Parameters[0].Value = remote;
        command.Parameters[1].Value = (short)direction;

        return await command.ExecuteScalarAsync(cancellationToken) is long position ? position : 0;
    }

    public Task SaveSyncPosition(string remote, SyncDirection direction, long position, CancellationToken cancellationToken)
    {
        return Execute(
            $"""
            INSERT INTO "{_schema}".sync_positions (remote, direction, position)
            VALUES ($1, $2, $3)
            ON CONFLICT (remote, direction) DO UPDATE SET position = excluded.position;
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });

                command.Parameters[0].Value = remote;
                command.Parameters[1].Value = (short)direction;
                command.Parameters[2].Value = position;
            },
            cancellationToken
        );
    }
}
