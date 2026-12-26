using Npgsql;
using NpgsqlTypes;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore
{
    public async Task<WorkStatus> RenewLeasesAndCheckForWork(WorkQuery query, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand($"""
            WITH renewed AS (
                UPDATE {_handlersTable} SET lease_until = $5
                WHERE handler_name IN (
                    SELECT handler_name FROM {_handlersTable} WHERE handler_name = ANY($1) AND lease_owner = $3 FOR UPDATE SKIP LOCKED
                )
            ), mine AS (
                SELECT COALESCE(SUM(handler.revision), 0)::bigint AS revisions,
                       COALESCE(bool_or(handler.lease_owner IS NULL OR (handler.lease_owner <> $3 AND handler.lease_until < $4)), FALSE) AS has_free
                FROM unnest($1::text[]) AS known (name)
                LEFT JOIN {_handlersTable} AS handler ON handler.handler_name = known.name
            )
            SELECT (SELECT COALESCE(MAX(global_position), 0) FROM {_eventsTable}),
                   mine.revisions,
                   COALESCE(
                       (SELECT sequence FROM {_jobsTable} WHERE state = 1 AND lease_until < $4 AND job_name = ANY($2) ORDER BY lease_until LIMIT 1),
                       (SELECT sequence FROM {_jobsTable} WHERE state IN (0, 2) AND run_at <= $4 AND job_name = ANY($2) ORDER BY run_at LIMIT 1)
                   ),
                   EXISTS (SELECT 1 FROM {_incomingTable}),
                   mine.has_free
            FROM mine;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

        command.Parameters[0].Value = query.HandlerNames.ToArray();
        command.Parameters[1].Value = query.JobNames.ToArray();
        command.Parameters[2].Value = query.WorkerId;
        command.Parameters[3].Value = query.Now;
        command.Parameters[4].Value = query.LeaseUntil;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        return new WorkStatus(
            NewestEvent: reader.GetInt64(0),
            ControlChanges: reader.GetInt64(1),
            FirstDueJob: reader.IsDBNull(2) ? null : reader.GetInt64(2),
            HasEventsToMove: reader.GetBoolean(3),
            HasFreeHandler: reader.GetBoolean(4)
        );
    }

    public async Task<DateTimeOffset?> FindNextJobTime(IReadOnlySet<string> jobNames, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand(
            $"SELECT run_at FROM {_jobsTable} WHERE state IN (0, 2) AND job_name = ANY($1) ORDER BY run_at LIMIT 1;",
            cancellationToken
        );

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });

        command.Parameters[0].Value = jobNames.ToArray();

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken) ? reader.GetFieldValue<DateTimeOffset>(0) : null;
    }
}
