using System.Data.Common;
using Npgsql;
using NpgsqlTypes;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore
{
    public async Task AddJob(NewJob newJob, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        var insert = new NpgsqlBatchCommand(
            $"""
            INSERT INTO {_jobsTable} (job_id, job_name, data, state, attempts, done, total, enqueued_at, run_at, metadata)
            VALUES ($1, $2, convert_from($3, 'UTF8')::jsonb, 0, 0, 0, 0, $4, $5, convert_from($6, 'UTF8')::jsonb);
            """
        );

        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea });

        insert.Parameters[0].Value = newJob.JobId;
        insert.Parameters[1].Value = newJob.JobName;
        insert.Parameters[2].Value = newJob.Data;
        insert.Parameters[3].Value = newJob.EnqueuedAt;
        insert.Parameters[4].Value = newJob.RunAt;
        insert.Parameters[5].Value = ValueOrDbNull(newJob.Metadata);

        var callerTransaction = transaction is null ? null : RequireNpgsqlTransaction(transaction);
        await using var batch = callerTransaction is null ? _dataSource.CreateBatch() : new NpgsqlBatch(callerTransaction.Connection, callerTransaction);
        batch.BatchCommands.Add(insert);
        batch.BatchCommands.Add(CreateNotifyCommand());

        await batch.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<StoredJob?> ClaimNextJob(
        IReadOnlySet<string> jobNames,
        string workerId,
        DateTimeOffset now,
        TimeSpan lease,
        CancellationToken cancellationToken
    )
    {
        if (jobNames.Count == 0)
        {
            return null;
        }

        await using var command = await CreateCommand($"""
            UPDATE {_jobsTable}
            SET state = 1, attempts = attempts + 1, started_at = $3, lease_owner = $2, lease_until = $4
            WHERE sequence = COALESCE(
                (
                    SELECT sequence FROM {_jobsTable}
                    WHERE state = 1 AND lease_until < $3 AND job_name = ANY($1)
                    ORDER BY lease_until
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                ),
                (
                    SELECT sequence FROM {_jobsTable}
                    WHERE state IN (0, 2) AND run_at <= $3 AND job_name = ANY($1)
                    ORDER BY run_at, sequence
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
            )
            RETURNING {_jobColumns};
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

        command.Parameters[0].Value = jobNames.ToArray();
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = now;
        command.Parameters[3].Value = now + lease;

        return await ReadSingleJob(command, cancellationToken);
    }

    public async Task<JobOwnership> RenewLease(Guid jobId, string workerId, DateTimeOffset leaseUntil, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand(
            $"UPDATE {_jobsTable} SET lease_until = $3 WHERE job_id = $1 AND state = 1 AND lease_owner = $2 RETURNING cancel_requested;",
            cancellationToken
        );

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

        command.Parameters[0].Value = jobId;
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = leaseUntil;

        var cancelRequested = await command.ExecuteScalarAsync(cancellationToken);

        return cancelRequested is bool requested
            ? new JobOwnership(Held: true, CancelRequested: requested)
            : new JobOwnership(Held: false, CancelRequested: false);
    }

    public Task SaveProgress(Guid jobId, string workerId, int done, int total, CancellationToken cancellationToken)
    {
        return UpdateHeldJob("done = $3, total = $4", jobId, workerId, command =>
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

            command.Parameters[2].Value = done;
            command.Parameters[3].Value = total;
        }, cancellationToken);
    }

    public Task CompleteJob(Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        return FinishHeldJob(JobState.Succeeded, jobId, workerId, now, cancellationToken);
    }

    public Task FailJobAttempt(
        Guid jobId,
        string workerId,
        string error,
        DateTimeOffset? retryAt,
        DateTimeOffset now,
        CancellationToken cancellationToken
    )
    {
        if (retryAt is { } nextRun)
        {
            return UpdateHeldJob(
                "state = 2, run_at = $3, last_error = $4, lease_owner = NULL, lease_until = NULL",
                jobId,
                workerId,
                command =>
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

                    command.Parameters[2].Value = nextRun;
                    command.Parameters[3].Value = error;
                },
                cancellationToken
            );
        }

        return UpdateHeldJob(
            "state = 4, finished_at = $3, last_error = $4, lease_owner = NULL, lease_until = NULL, cancel_requested = FALSE",
            jobId,
            workerId,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

                command.Parameters[2].Value = now;
                command.Parameters[3].Value = error;
            },
            cancellationToken
        );
    }

    public Task CancelRunningJob(Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        return FinishHeldJob(JobState.Canceled, jobId, workerId, now, cancellationToken);
    }

    public Task ReleaseJob(Guid jobId, string workerId, CancellationToken cancellationToken)
    {
        return UpdateHeldJob(
            "state = CASE WHEN attempts > 1 THEN 2 ELSE 0 END, attempts = attempts - 1, lease_owner = NULL, lease_until = NULL",
            jobId,
            workerId,
            _ => { },
            cancellationToken
        );
    }

    public async Task<StoredJob?> GetJob(Guid jobId, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand($"SELECT {_jobColumns} FROM {_jobsTable} WHERE job_id = $1;", cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });

        command.Parameters[0].Value = jobId;

        return await ReadSingleJob(command, cancellationToken);
    }

    public async Task<IReadOnlyList<StoredJob>> GetJobs(JobState? state, int limit, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand($"""
            SELECT {_jobColumns} FROM {_jobsTable}
            WHERE $1::smallint IS NULL OR state = $1
            ORDER BY sequence DESC
            LIMIT $2;
            """, cancellationToken);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

        command.Parameters[0].Value = state is { } value ? (short)value : DBNull.Value;
        command.Parameters[1].Value = limit;

        var jobs = new List<StoredJob>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            jobs.Add(ReadJob(reader));
        }

        return jobs;
    }

    public async Task<bool> RequestCancel(Guid jobId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var changed = await Execute(
            $"""
            UPDATE {_jobsTable} SET
                state = CASE WHEN state IN (0, 2) THEN 5 ELSE state END,
                finished_at = CASE WHEN state IN (0, 2) THEN $2 ELSE finished_at END,
                cancel_requested = CASE WHEN state = 1 THEN TRUE ELSE cancel_requested END
            WHERE job_id = $1 AND state IN (0, 1, 2);
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

                command.Parameters[0].Value = jobId;
                command.Parameters[1].Value = now;
            },
            cancellationToken
        );

        return changed > 0;
    }

    public Task<int> DeleteFinishedJobs(DateTimeOffset finishedBefore, int maxCount, CancellationToken cancellationToken)
    {
        return Execute(
            $"""
            DELETE FROM {_jobsTable}
            WHERE sequence IN (
                SELECT sequence FROM {_jobsTable}
                WHERE state IN (3, 5) AND finished_at < $1
                LIMIT $2
            );
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer });

                command.Parameters[0].Value = finishedBefore;
                command.Parameters[1].Value = maxCount;
            },
            cancellationToken
        );
    }

    public async Task<bool> RetryJob(Guid jobId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var changed = await Execute(
            $"""
            UPDATE {_jobsTable} SET
                state = 0, attempts = 0, done = 0, total = 0, last_error = NULL, run_at = $2,
                started_at = NULL, finished_at = NULL, cancel_requested = FALSE
            WHERE job_id = $1 AND state IN (4, 5);
            """,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

                command.Parameters[0].Value = jobId;
                command.Parameters[1].Value = now;
            },
            cancellationToken
        );

        if (changed > 0)
        {
            await Execute(
                "SELECT pg_notify($1, '');",
                command =>
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

                    command.Parameters[0].Value = _notifyChannel;
                },
                cancellationToken
            );
        }

        return changed > 0;
    }

    private Task FinishHeldJob(JobState state, Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        return UpdateHeldJob(
            "state = $3, finished_at = $4, lease_owner = NULL, lease_until = NULL, cancel_requested = FALSE",
            jobId,
            workerId,
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz });

                command.Parameters[2].Value = (short)state;
                command.Parameters[3].Value = now;
            },
            cancellationToken
        );
    }

    private Task UpdateHeldJob(
        string assignments,
        Guid jobId,
        string workerId,
        Action<NpgsqlCommand> addValues,
        CancellationToken cancellationToken
    )
    {
        return Execute(
            $"UPDATE {_jobsTable} SET {assignments} WHERE job_id = $1 AND state = 1 AND lease_owner = $2;",
            command =>
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

                command.Parameters[0].Value = jobId;
                command.Parameters[1].Value = workerId;

                addValues(command);
            },
            cancellationToken
        );
    }

    private static async Task<StoredJob?> ReadSingleJob(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken) ? ReadJob(reader) : null;
    }

    private static StoredJob ReadJob(NpgsqlDataReader reader)
    {
        return new StoredJob(
            JobId: reader.GetGuid(0),
            JobName: reader.GetString(1),
            Data: reader.GetFieldValue<byte[]>(2),
            State: (JobState)reader.GetInt16(3),
            Attempts: reader.GetInt32(4),
            Done: reader.GetInt32(5),
            Total: reader.GetInt32(6),
            LastError: reader.IsDBNull(7) ? null : reader.GetString(7),
            EnqueuedAt: reader.GetFieldValue<DateTimeOffset>(8),
            RunAt: reader.GetFieldValue<DateTimeOffset>(9),
            StartedAt: reader.IsDBNull(10) ? null : reader.GetFieldValue<DateTimeOffset>(10),
            FinishedAt: reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11),
            LeaseOwner: reader.IsDBNull(12) ? null : reader.GetString(12),
            LeaseUntil: reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
            CancelRequested: reader.GetBoolean(14),
            Metadata: reader.IsDBNull(15) ? null : reader.GetFieldValue<byte[]>(15)
        );
    }
}
