using Microsoft.Data.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Sqlite;

internal sealed partial class SqliteStore
{
    private const double RenewLeaseBelow = 0.7;

    public async Task<IReadOnlyList<HandlerCursor>> LoadCursors(
        string handlerName,
        IReadOnlyCollection<string> streams,
        CancellationToken cancellationToken
    )
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();

        command.Parameters.Add("$1", SqliteType.Text);

        command.Parameters[0].Value = handlerName;

        command.CommandText = $"""
            SELECT stream, position, state, attempts, last_error, retry_at
            FROM pulsesharp_cursors
            WHERE handler_name = $1 AND stream IN ({AddList(command, streams)});
            """;

        return await ReadCursors(command, handlerName, cancellationToken);
    }

    public async Task<IReadOnlyList<HandlerCursor>> FindCursors(CursorQuery query, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT stream, position, state, attempts, last_error, retry_at
            FROM pulsesharp_cursors
            WHERE handler_name = $1 {CursorStateCondition(query.State)}
              AND ($2 IS NULL OR stream > $2)
            ORDER BY stream
            LIMIT $3;
            """;

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Text);
        command.Parameters.Add("$3", SqliteType.Integer);

        command.Parameters[0].Value = query.HandlerName;
        command.Parameters[1].Value = ValueOrDbNull(query.AfterStream);
        command.Parameters[2].Value = query.MaxCount;

        return await ReadCursors(command, query.HandlerName, cancellationToken);
    }

    public async Task<bool> SaveHandlerProgress(HandlerProgress progress, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);

        await using (var move = connection.CreateCommand())
        {
            move.Transaction = transaction;

            move.CommandText = """
                UPDATE pulsesharp_handlers SET position = $4
                WHERE handler_name = $1 AND lease_owner = $2 AND revision = $3;
                """;

            move.Parameters.Add("$1", SqliteType.Text);
            move.Parameters.Add("$2", SqliteType.Text);
            move.Parameters.Add("$3", SqliteType.Integer);
            move.Parameters.Add("$4", SqliteType.Integer);

            move.Parameters[0].Value = progress.HandlerName;
            move.Parameters[1].Value = progress.WorkerId;
            move.Parameters[2].Value = progress.Revision;
            move.Parameters[3].Value = progress.Position;

            if (await move.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                return false;
            }
        }

        foreach (var cursor in progress.Cursors)
        {
            await SaveCursor(connection, transaction, cursor, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);

        return true;
    }

    public async Task<HandlerOwnership> LeaseHandler(
        string handlerName,
        string workerId,
        DateTimeOffset now,
        TimeSpan duration,
        CancellationToken cancellationToken
    )
    {
        await using var connection = await OpenConnection(cancellationToken);

        if (await FindLeaseThatNeedsNoChange(connection, handlerName, workerId, now, duration, cancellationToken) is { } settled)
        {
            return settled;
        }

        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;

        command.CommandText = """
            INSERT INTO pulsesharp_handlers (handler_name, lease_owner, lease_until, revision)
            VALUES ($1, NULL, NULL, 0)
            ON CONFLICT (handler_name) DO NOTHING;

            UPDATE pulsesharp_handlers SET lease_owner = $2, lease_until = $4, revision = revision + (lease_owner IS NOT $2)
            WHERE handler_name = $1 AND (lease_owner IS NULL OR lease_owner = $2 OR lease_until < $3);

            SELECT lease_owner = $2, revision, position FROM pulsesharp_handlers WHERE handler_name = $1;
            """;

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Text);
        command.Parameters.Add("$3", SqliteType.Integer);
        command.Parameters.Add("$4", SqliteType.Integer);

        command.Parameters[0].Value = handlerName;
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = now.UtcTicks;
        command.Parameters[3].Value = (now + duration).UtcTicks;

        HandlerOwnership status;

        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);

            status = new HandlerOwnership(Held: reader.GetInt64(0) != 0, reader.GetInt64(1), reader.GetInt64(2));
        }

        await transaction.CommitAsync(cancellationToken);

        return status;
    }

    public Task ReleaseHandler(string handlerName, string workerId, CancellationToken cancellationToken)
    {
        return Execute(
            "UPDATE pulsesharp_handlers SET lease_owner = NULL, lease_until = NULL WHERE handler_name = $1 AND lease_owner = $2;",
            command =>
            {
                command.Parameters.Add("$1", SqliteType.Text);
                command.Parameters.Add("$2", SqliteType.Text);

                command.Parameters[0].Value = handlerName;
                command.Parameters[1].Value = workerId;
            },
            cancellationToken
        );
    }

    public async Task ChangeCursor(HandlerCursor cursor, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);

        await ReviseHandler(connection, transaction, cursor.HandlerName, string.Empty, cancellationToken);
        await SaveCursor(connection, transaction, cursor, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    public async Task<int> RetryFailedCursors(string handlerName, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);

        await using var retry = connection.CreateCommand();
        retry.Transaction = transaction;

        retry.CommandText = $"""
            UPDATE pulsesharp_cursors SET state = {(int)CursorState.CatchingUp}, attempts = 0, last_error = NULL, retry_at = NULL
            WHERE handler_name = $1 {CursorStateCondition(CursorState.Failed)};
            """;

        retry.Parameters.Add("$1", SqliteType.Text);

        retry.Parameters[0].Value = handlerName;

        var retried = await retry.ExecuteNonQueryAsync(cancellationToken);

        if (retried > 0)
        {
            await ReviseHandler(connection, transaction, handlerName, string.Empty, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);

        return retried;
    }

    public async Task ResetHandler(string handlerName, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);

        await ReviseHandler(connection, transaction, handlerName, ", position = 0", cancellationToken);

        await using var delete = connection.CreateCommand();
        delete.Transaction = transaction;

        delete.CommandText = "DELETE FROM pulsesharp_cursors WHERE handler_name = $1;";

        delete.Parameters.Add("$1", SqliteType.Text);

        delete.Parameters[0].Value = handlerName;

        await delete.ExecuteNonQueryAsync(cancellationToken);

        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task<HandlerOwnership?> FindLeaseThatNeedsNoChange(
        SqliteConnection connection,
        string handlerName,
        string workerId,
        DateTimeOffset now,
        TimeSpan duration,
        CancellationToken cancellationToken
    )
    {
        await using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT lease_owner = $2, revision, position FROM pulsesharp_handlers
            WHERE handler_name = $1
              AND ((lease_owner = $2 AND lease_until > $4) OR (lease_owner <> $2 AND lease_until >= $3));
            """;

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Text);
        command.Parameters.Add("$3", SqliteType.Integer);
        command.Parameters.Add("$4", SqliteType.Integer);

        command.Parameters[0].Value = handlerName;
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = now.UtcTicks;
        command.Parameters[3].Value = (now + duration * RenewLeaseBelow).UtcTicks;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken)
            ? new HandlerOwnership(Held: reader.GetInt64(0) != 0, reader.GetInt64(1), reader.GetInt64(2))
            : null;
    }

    private static string CursorStateCondition(CursorState? state)
    {
        return state switch
        {
            null => string.Empty,
            CursorState.Active => "AND state = 0",
            { } wanted => $"AND state <> 0 AND state = {(int)wanted}"
        };
    }

    private static async Task ReviseHandler(
        SqliteConnection connection,
        SqliteTransaction transaction,
        string handlerName,
        string alsoSet,
        CancellationToken cancellationToken
    )
    {
        await using var revise = connection.CreateCommand();
        revise.Transaction = transaction;

        revise.CommandText = $"""
            INSERT INTO pulsesharp_handlers (handler_name, lease_owner, lease_until, revision)
            VALUES ($1, NULL, NULL, 1)
            ON CONFLICT (handler_name) DO UPDATE SET revision = revision + 1{alsoSet};
            """;

        revise.Parameters.Add("$1", SqliteType.Text);

        revise.Parameters[0].Value = handlerName;

        await revise.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task SaveCursor(
        SqliteConnection connection,
        SqliteTransaction transaction,
        HandlerCursor cursor,
        CancellationToken cancellationToken
    )
    {
        await using var save = connection.CreateCommand();
        save.Transaction = transaction;

        save.CommandText = """
            INSERT INTO pulsesharp_cursors (handler_name, stream, position, state, attempts, last_error, retry_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (handler_name, stream) DO UPDATE SET
                position = excluded.position, state = excluded.state, attempts = excluded.attempts,
                last_error = excluded.last_error, retry_at = excluded.retry_at;
            """;

        save.Parameters.Add("$1", SqliteType.Text);
        save.Parameters.Add("$2", SqliteType.Text);
        save.Parameters.Add("$3", SqliteType.Integer);
        save.Parameters.Add("$4", SqliteType.Integer);
        save.Parameters.Add("$5", SqliteType.Integer);
        save.Parameters.Add("$6", SqliteType.Text);
        save.Parameters.Add("$7", SqliteType.Integer);

        save.Parameters[0].Value = cursor.HandlerName;
        save.Parameters[1].Value = cursor.Stream;
        save.Parameters[2].Value = cursor.Position;
        save.Parameters[3].Value = (int)cursor.State;
        save.Parameters[4].Value = cursor.Attempts;
        save.Parameters[5].Value = ValueOrDbNull(cursor.LastError);
        save.Parameters[6].Value = TicksOrDbNull(cursor.RetryAt);

        await save.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<IReadOnlyList<HandlerCursor>> ReadCursors(SqliteCommand command, string handlerName, CancellationToken cancellationToken)
    {
        var cursors = new List<HandlerCursor>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            cursors.Add(new HandlerCursor(
                handlerName,
                reader.GetString(0),
                reader.GetInt64(1),
                (CursorState)reader.GetInt32(2),
                reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : FromTicks(reader.GetInt64(5))
            ));
        }

        return cursors;
    }
}
