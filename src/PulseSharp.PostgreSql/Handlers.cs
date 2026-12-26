using Npgsql;
using NpgsqlTypes;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore
{
    private const double RenewLeaseBelow = 0.7;
    private const string ReplaceExistingCursor = """
        ON CONFLICT (handler_name, stream) DO UPDATE SET
            position = excluded.position, state = excluded.state, attempts = excluded.attempts,
            last_error = excluded.last_error, retry_at = excluded.retry_at
        """;

    public async Task<IReadOnlyList<HandlerCursor>> LoadCursors(
        string handlerName,
        IReadOnlyCollection<string> streams,
        CancellationToken cancellationToken
    )
    {
        await using var command = await CreateCommand($"""
            SELECT stream, position, state, attempts, last_error, retry_at
            FROM {_cursorsTable}
            WHERE handler_name = $1 AND stream = ANY($2);
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });

        command.Parameters[0].Value = handlerName;
        command.Parameters[1].Value = streams.ToArray();

        return await ReadCursors(command, handlerName, cancellationToken);
    }

    public async Task<IReadOnlyList<HandlerCursor>> FindCursors(CursorQuery query, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand($"""
            SELECT stream, position, state, attempts, last_error, retry_at
            FROM {_cursorsTable}
            WHERE handler_name = $1 {CursorStateCondition(query.State)}
              AND ($2::text IS NULL OR stream > $2::text)
            ORDER BY stream
            LIMIT $3;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

        command.Parameters[0].Value = query.HandlerName;
        command.Parameters[1].Value = ValueOrDbNull(query.AfterStream);
        command.Parameters[2].Value = query.MaxCount;

        return await ReadCursors(command, query.HandlerName, cancellationToken);
    }

    public async Task<bool> SaveHandlerProgress(HandlerProgress progress, CancellationToken cancellationToken)
    {
        var cursors = progress.Cursors;

        await using var command = await CreateCommand($"""
            WITH held AS (
                UPDATE {_handlersTable} SET position = $4
                WHERE handler_name = $1 AND lease_owner = $2 AND revision = $3
                RETURNING handler_name
            ), saved AS (
                INSERT INTO {_cursorsTable} (handler_name, stream, position, state, attempts, last_error, retry_at)
                SELECT held.handler_name, changed.*
                FROM held, unnest($5::text[], $6::bigint[], $7::smallint[], $8::int[], $9::text[], $10::timestamptz[]) AS changed
                {ReplaceExistingCursor}
            )
            SELECT EXISTS (SELECT 1 FROM held);
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz });

        command.Parameters[0].Value = progress.HandlerName;
        command.Parameters[1].Value = progress.WorkerId;
        command.Parameters[2].Value = progress.Revision;
        command.Parameters[3].Value = progress.Position;
        command.Parameters[4].Value = cursors.Select(cursor => cursor.Stream).ToArray();
        command.Parameters[5].Value = cursors.Select(cursor => cursor.Position).ToArray();
        command.Parameters[6].Value = cursors.Select(cursor => (short)cursor.State).ToArray();
        command.Parameters[7].Value = cursors.Select(cursor => cursor.Attempts).ToArray();
        command.Parameters[8].Value = cursors.Select(cursor => cursor.LastError).ToArray();
        command.Parameters[9].Value = cursors.Select(cursor => cursor.RetryAt).ToArray();

        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    public async Task<HandlerOwnership> LeaseHandler(
        string handlerName,
        string workerId,
        DateTimeOffset now,
        TimeSpan duration,
        CancellationToken cancellationToken
    )
    {
        await using var command = await CreateCommand($"""
            WITH settled AS (
                SELECT lease_owner = $2 AS held, revision, position FROM {_handlersTable}
                WHERE handler_name = $1
                  AND ((lease_owner = $2 AND lease_until > $5) OR (lease_owner <> $2 AND lease_until >= $3))
            ), taken AS (
                INSERT INTO {_handlersTable} AS handler (handler_name, lease_owner, lease_until, revision)
                SELECT $1, $2, $4, 0 WHERE NOT EXISTS (SELECT 1 FROM settled)
                ON CONFLICT (handler_name) DO UPDATE SET lease_owner = $2, lease_until = $4,
                    revision = handler.revision + CASE WHEN handler.lease_owner = $2 THEN 0 ELSE 1 END
                    WHERE handler.lease_owner IS NULL OR handler.lease_owner = $2 OR handler.lease_until < $3
                RETURNING TRUE, revision, position
            )
            SELECT * FROM settled UNION ALL SELECT * FROM taken;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

        command.Parameters[0].Value = handlerName;
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = now;
        command.Parameters[3].Value = now + duration;
        command.Parameters[4].Value = now + duration * RenewLeaseBelow;

        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                return new HandlerOwnership(reader.GetBoolean(0), reader.GetInt64(1), reader.GetInt64(2));
            }
        }

        await using var current = await CreateCommand($"SELECT revision, position FROM {_handlersTable} WHERE handler_name = $1;", cancellationToken);

        current.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        current.Parameters[0].Value = handlerName;

        await using var held = await current.ExecuteReaderAsync(cancellationToken);
        await held.ReadAsync(cancellationToken);

        return new HandlerOwnership(Held: false, held.GetInt64(0), held.GetInt64(1));
    }

    public Task ReleaseHandler(string handlerName, string workerId, CancellationToken cancellationToken)
    {
        return Execute(
            $"""
            WITH released AS (
                UPDATE {_handlersTable} SET lease_owner = NULL, lease_until = NULL WHERE handler_name = $1 AND lease_owner = $2 RETURNING 1
            )
            SELECT pg_notify($3, '') FROM released;
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

                command.Parameters[0].Value = handlerName;
                command.Parameters[1].Value = workerId;
                command.Parameters[2].Value = _notifyChannel;
            },
            cancellationToken
        );
    }

    public async Task ChangeCursor(HandlerCursor cursor, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        await using var batch = _dataSource.CreateBatch();
        batch.BatchCommands.Add(CreateReviseHandlerCommand(cursor.HandlerName));
        batch.BatchCommands.Add(CreateSaveCursorCommand(cursor));
        batch.BatchCommands.Add(CreateNotifyCommand());

        await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<int> RetryFailedCursors(string handlerName, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        var failed = $"handler_name = $1 {CursorStateCondition(CursorState.Failed)}";

        var lockHandler = new NpgsqlBatchCommand($"UPDATE {_handlersTable} SET revision = revision WHERE handler_name = $1;");

        lockHandler.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        lockHandler.Parameters[0].Value = handlerName;

        var revise = new NpgsqlBatchCommand(
            $"UPDATE {_handlersTable} SET revision = revision + 1 WHERE handler_name = $1 AND EXISTS (SELECT 1 FROM {_cursorsTable} WHERE {failed});"
        );

        revise.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        revise.Parameters[0].Value = handlerName;

        var retry = new NpgsqlBatchCommand(
            $"""
            WITH changed AS (
                UPDATE {_cursorsTable} SET state = {(int)CursorState.CatchingUp}, attempts = 0, last_error = NULL, retry_at = NULL
                WHERE {failed}
                RETURNING 1
            )
            SELECT count(*)::int FROM changed;
            """
        );

        retry.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        retry.Parameters[0].Value = handlerName;

        await using var batch = _dataSource.CreateBatch();
        batch.BatchCommands.Add(lockHandler);
        batch.BatchCommands.Add(revise);
        batch.BatchCommands.Add(retry);
        batch.BatchCommands.Add(CreateNotifyCommand());

        return (int)(await batch.ExecuteScalarAsync(cancellationToken))!;
    }

    public async Task ResetHandler(string handlerName, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        var moveToStart = new NpgsqlBatchCommand($"UPDATE {_handlersTable} SET position = 0 WHERE handler_name = $1;");

        moveToStart.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        moveToStart.Parameters[0].Value = handlerName;

        var deleteCursors = new NpgsqlBatchCommand($"DELETE FROM {_cursorsTable} WHERE handler_name = $1;");

        deleteCursors.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        deleteCursors.Parameters[0].Value = handlerName;

        await using var batch = _dataSource.CreateBatch();
        batch.BatchCommands.Add(CreateReviseHandlerCommand(handlerName));
        batch.BatchCommands.Add(moveToStart);
        batch.BatchCommands.Add(deleteCursors);
        batch.BatchCommands.Add(CreateNotifyCommand());

        await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    private static string CursorStateCondition(CursorState? state)
    {
        return state is { } wanted ? $"AND state = {(int)wanted}" : string.Empty;
    }

    private NpgsqlBatchCommand CreateReviseHandlerCommand(string handlerName)
    {
        var revise = new NpgsqlBatchCommand(
            $"""
            INSERT INTO {_handlersTable} AS handler (handler_name, lease_owner, lease_until, revision)
            VALUES ($1, NULL, NULL, 1)
            ON CONFLICT (handler_name) DO UPDATE SET revision = handler.revision + 1;
            """
        );

        revise.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        revise.Parameters[0].Value = handlerName;

        return revise;
    }

    private NpgsqlBatchCommand CreateSaveCursorCommand(HandlerCursor cursor)
    {
        var save = new NpgsqlBatchCommand(
            $"""
            INSERT INTO {_cursorsTable} (handler_name, stream, position, state, attempts, last_error, retry_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            {ReplaceExistingCursor};
            """
        );

        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

        save.Parameters[0].Value = cursor.HandlerName;
        save.Parameters[1].Value = cursor.Stream;
        save.Parameters[2].Value = cursor.Position;
        save.Parameters[3].Value = (short)cursor.State;
        save.Parameters[4].Value = cursor.Attempts;
        save.Parameters[5].Value = ValueOrDbNull(cursor.LastError);
        save.Parameters[6].Value = ValueOrDbNull(cursor.RetryAt);

        return save;
    }

    private static async Task<IReadOnlyList<HandlerCursor>> ReadCursors(NpgsqlCommand command, string handlerName, CancellationToken cancellationToken)
    {
        var cursors = new List<HandlerCursor>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            cursors.Add(new HandlerCursor(
                handlerName,
                reader.GetString(0),
                reader.GetInt64(1),
                (CursorState)reader.GetInt16(2),
                reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5)
            ));
        }

        return cursors;
    }
}
