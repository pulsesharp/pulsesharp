using Microsoft.Data.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Sqlite;

internal sealed partial class SqliteStore
{
    public async Task<int> AppendReplicated(IReadOnlyList<NewEvent> events, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(cancellationToken);

        var saved = 0;

        foreach (var newEvent in events)
        {
            saved += await InsertEvent(connection, transaction, newEvent, cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);

        return saved;
    }

    public Task<EventPage> ReadForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        return ReadPage(command => SyncCondition(command, query), query.AfterPosition, query.MaxCount, cancellationToken);
    }

    public async Task<int> CountForSync(SyncQuery query, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();

        command.Parameters.Add("$1", SqliteType.Integer);
        command.Parameters.Add("$2", SqliteType.Integer);

        command.Parameters[0].Value = query.AfterPosition;
        command.Parameters[1].Value = query.MaxCount;

        command.CommandText = $"""
            SELECT COUNT(*) FROM (
                SELECT 1 FROM pulsesharp_events
                WHERE global_position > $1 AND {SyncCondition(command, query)}
                LIMIT $2
            );
            """;

        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async Task<long> LoadSyncPosition(string remote, SyncDirection direction, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT position FROM pulsesharp_sync_positions WHERE remote = $1 AND direction = $2;";

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Integer);

        command.Parameters[0].Value = remote;
        command.Parameters[1].Value = (int)direction;

        return await command.ExecuteScalarAsync(cancellationToken) is long position ? position : 0;
    }

    public Task SaveSyncPosition(string remote, SyncDirection direction, long position, CancellationToken cancellationToken)
    {
        return Execute(
            """
            INSERT INTO pulsesharp_sync_positions (remote, direction, position)
            VALUES ($1, $2, $3)
            ON CONFLICT (remote, direction) DO UPDATE SET position = excluded.position;
            """,
            command =>
            {
                command.Parameters.Add("$1", SqliteType.Text);
                command.Parameters.Add("$2", SqliteType.Integer);
                command.Parameters.Add("$3", SqliteType.Integer);

                command.Parameters[0].Value = remote;
                command.Parameters[1].Value = (int)direction;
                command.Parameters[2].Value = position;
            },
            cancellationToken
        );
    }

    private static string SyncCondition(SqliteCommand command, SyncQuery query)
    {
        var origin = AddNext(command, ValueOrDbNull(query.Origin));
        var exceptOrigin = AddNext(command, ValueOrDbNull(query.ExceptOrigin));

        var conditions = new List<string> { $"({origin} IS NULL OR origin = {origin})", $"({exceptOrigin} IS NULL OR origin <> {exceptOrigin})" };

        if (query.StreamPrefixes.Count > 0)
        {
            var prefixes = query.StreamPrefixes.Select(prefix => AddNext(command, prefix));

            conditions.Add($"({string.Join(" OR ", prefixes.Select(prefix => $"substr(stream, 1, length({prefix})) = {prefix}"))})");
        }

        return string.Join(" AND ", conditions);
    }
}
