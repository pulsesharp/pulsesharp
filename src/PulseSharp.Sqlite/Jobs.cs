using System.Data.Common;
using Microsoft.Data.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Sqlite;

internal sealed partial class SqliteStore
{
    private const string JobColumns =
        "job_id, job_name, data, state, attempts, done, total, last_error, enqueued_at, run_at, " +
        "started_at, finished_at, lease_owner, lease_until, cancel_requested, metadata";
    private const string HeldByWorker = "job_id = $1 AND state = 1 AND lease_owner = $2";

    public async Task AddJob(NewJob newJob, DbTransaction? transaction, CancellationToken cancellationToken)
    {
        if (transaction is not null)
        {
            var callerTransaction = RequireSqliteTransaction(transaction);

            await EnsureSchema(cancellationToken);
            await InsertJob(callerTransaction.Connection!, callerTransaction, newJob, cancellationToken);

            return;
        }

        await using var connection = await OpenConnection(cancellationToken);

        await InsertJob(connection, null, newJob, cancellationToken);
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

        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();

        command.Parameters.Add("$1", SqliteType.Integer);
        command.Parameters.Add("$2", SqliteType.Text);
        command.Parameters.Add("$3", SqliteType.Integer);

        command.Parameters[0].Value = now.UtcTicks;
        command.Parameters[1].Value = workerId;
        command.Parameters[2].Value = (now + lease).UtcTicks;

        command.CommandText = $"""
            UPDATE pulsesharp_jobs
            SET state = 1, attempts = attempts + 1, started_at = $1, lease_owner = $2, lease_until = $3
            WHERE sequence = (
                SELECT sequence FROM pulsesharp_jobs
                WHERE job_name IN ({AddList(command, jobNames)})
                  AND ((state IN (0, 2) AND run_at <= $1) OR (state = 1 AND lease_until < $1))
                ORDER BY run_at, sequence
                LIMIT 1
            )
            RETURNING {JobColumns};
            """;

        return await ReadSingleJob(command, cancellationToken);
    }

    public async Task<JobOwnership> RenewLease(Guid jobId, string workerId, DateTimeOffset leaseUntil, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = $"UPDATE pulsesharp_jobs SET lease_until = $3 WHERE {HeldByWorker} RETURNING cancel_requested;";

        AddHolderParameters(command, jobId, workerId);

        command.Parameters.Add("$3", SqliteType.Integer);

        command.Parameters[2].Value = leaseUntil.UtcTicks;

        var cancelRequested = await command.ExecuteScalarAsync(cancellationToken);

        return cancelRequested is null
            ? new JobOwnership(Held: false, CancelRequested: false)
            : new JobOwnership(Held: true, CancelRequested: (long)cancelRequested != 0);
    }

    public Task SaveProgress(Guid jobId, string workerId, int done, int total, CancellationToken cancellationToken)
    {
        return UpdateHeldJob("done = $3, total = $4", jobId, workerId, command =>
        {
            command.Parameters.Add("$3", SqliteType.Integer);
            command.Parameters.Add("$4", SqliteType.Integer);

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
                    command.Parameters.Add("$3", SqliteType.Integer);
                    command.Parameters.Add("$4", SqliteType.Text);

                    command.Parameters[2].Value = nextRun.UtcTicks;
                    command.Parameters[3].Value = error;
                },
                cancellationToken
            );
        }

        return UpdateHeldJob(
            "state = 4, finished_at = $3, last_error = $4, lease_owner = NULL, lease_until = NULL, cancel_requested = 0",
            jobId,
            workerId,
            command =>
            {
                command.Parameters.Add("$3", SqliteType.Integer);
                command.Parameters.Add("$4", SqliteType.Text);

                command.Parameters[2].Value = now.UtcTicks;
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
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = $"SELECT {JobColumns} FROM pulsesharp_jobs WHERE job_id = $1;";

        command.Parameters.Add("$1", SqliteType.Text);

        command.Parameters[0].Value = jobId.ToString();

        return await ReadSingleJob(command, cancellationToken);
    }

    public async Task<IReadOnlyList<StoredJob>> GetJobs(JobState? state, int limit, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = $"""
            SELECT {JobColumns} FROM pulsesharp_jobs
            WHERE $1 IS NULL OR state = $1
            ORDER BY sequence DESC
            LIMIT $2;
            """;

        command.Parameters.Add("$1", SqliteType.Integer);
        command.Parameters.Add("$2", SqliteType.Integer);

        command.Parameters[0].Value = state is { } value ? (int)value : DBNull.Value;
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
            """
            UPDATE pulsesharp_jobs SET
                state = CASE WHEN state IN (0, 2) THEN 5 ELSE state END,
                finished_at = CASE WHEN state IN (0, 2) THEN $2 ELSE finished_at END,
                cancel_requested = CASE WHEN state = 1 THEN 1 ELSE cancel_requested END
            WHERE job_id = $1 AND state IN (0, 1, 2);
            """,
            command =>
            {
                command.Parameters.Add("$1", SqliteType.Text);
                command.Parameters.Add("$2", SqliteType.Integer);

                command.Parameters[0].Value = jobId.ToString();
                command.Parameters[1].Value = now.UtcTicks;
            },
            cancellationToken
        );

        return changed > 0;
    }

    public Task<int> DeleteFinishedJobs(DateTimeOffset finishedBefore, int maxCount, CancellationToken cancellationToken)
    {
        return Execute(
            """
            DELETE FROM pulsesharp_jobs
            WHERE sequence IN (
                SELECT sequence FROM pulsesharp_jobs
                WHERE state IN (3, 5) AND finished_at < $1
                LIMIT $2
            );
            """,
            command =>
            {
                command.Parameters.Add("$1", SqliteType.Integer);
                command.Parameters.Add("$2", SqliteType.Integer);

                command.Parameters[0].Value = finishedBefore.UtcTicks;
                command.Parameters[1].Value = maxCount;
            },
            cancellationToken
        );
    }

    public async Task<bool> RetryJob(Guid jobId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var changed = await Execute(
            """
            UPDATE pulsesharp_jobs SET
                state = 0, attempts = 0, done = 0, total = 0, last_error = NULL, run_at = $2,
                started_at = NULL, finished_at = NULL, cancel_requested = 0
            WHERE job_id = $1 AND state IN (4, 5);
            """,
            command =>
            {
                command.Parameters.Add("$1", SqliteType.Text);
                command.Parameters.Add("$2", SqliteType.Integer);

                command.Parameters[0].Value = jobId.ToString();
                command.Parameters[1].Value = now.UtcTicks;
            },
            cancellationToken
        );

        return changed > 0;
    }

    private static async Task InsertJob(
        SqliteConnection connection,
        SqliteTransaction? transaction,
        NewJob newJob,
        CancellationToken cancellationToken
    )
    {
        await using var command = connection.CreateCommand();
        command.Transaction = transaction;

        command.CommandText = """
            INSERT INTO pulsesharp_jobs (job_id, job_name, data, state, attempts, done, total, enqueued_at, run_at, metadata)
            VALUES ($1, $2, $3, 0, 0, 0, 0, $4, $5, $6);
            """;

        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Text);
        command.Parameters.Add("$3", SqliteType.Blob);
        command.Parameters.Add("$4", SqliteType.Integer);
        command.Parameters.Add("$5", SqliteType.Integer);
        command.Parameters.Add("$6", SqliteType.Blob);

        command.Parameters[0].Value = newJob.JobId.ToString();
        command.Parameters[1].Value = newJob.JobName;
        command.Parameters[2].Value = newJob.Data;
        command.Parameters[3].Value = newJob.EnqueuedAt.UtcTicks;
        command.Parameters[4].Value = newJob.RunAt.UtcTicks;
        command.Parameters[5].Value = ValueOrDbNull(newJob.Metadata);

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private Task FinishHeldJob(JobState state, Guid jobId, string workerId, DateTimeOffset now, CancellationToken cancellationToken)
    {
        return UpdateHeldJob(
            "state = $3, finished_at = $4, lease_owner = NULL, lease_until = NULL, cancel_requested = 0",
            jobId,
            workerId,
            command =>
            {
                command.Parameters.Add("$3", SqliteType.Integer);
                command.Parameters.Add("$4", SqliteType.Integer);

                command.Parameters[2].Value = (int)state;
                command.Parameters[3].Value = now.UtcTicks;
            },
            cancellationToken
        );
    }

    private Task UpdateHeldJob(
        string assignments,
        Guid jobId,
        string workerId,
        Action<SqliteCommand> addParameters,
        CancellationToken cancellationToken
    )
    {
        return Execute(
            $"UPDATE pulsesharp_jobs SET {assignments} WHERE {HeldByWorker};",
            command =>
            {
                AddHolderParameters(command, jobId, workerId);
                addParameters(command);
            },
            cancellationToken
        );
    }

    private static void AddHolderParameters(SqliteCommand command, Guid jobId, string workerId)
    {
        command.Parameters.Add("$1", SqliteType.Text);
        command.Parameters.Add("$2", SqliteType.Text);

        command.Parameters[0].Value = jobId.ToString();
        command.Parameters[1].Value = workerId;
    }

    private static async Task<StoredJob?> ReadSingleJob(SqliteCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        return await reader.ReadAsync(cancellationToken) ? ReadJob(reader) : null;
    }

    private static StoredJob ReadJob(SqliteDataReader reader)
    {
        return new StoredJob(
            JobId: Guid.Parse(reader.GetString(0)),
            JobName: reader.GetString(1),
            Data: (byte[])reader.GetValue(2),
            State: (JobState)reader.GetInt32(3),
            Attempts: reader.GetInt32(4),
            Done: reader.GetInt32(5),
            Total: reader.GetInt32(6),
            LastError: reader.IsDBNull(7) ? null : reader.GetString(7),
            EnqueuedAt: FromTicks(reader.GetInt64(8)),
            RunAt: FromTicks(reader.GetInt64(9)),
            StartedAt: reader.IsDBNull(10) ? null : FromTicks(reader.GetInt64(10)),
            FinishedAt: reader.IsDBNull(11) ? null : FromTicks(reader.GetInt64(11)),
            LeaseOwner: reader.IsDBNull(12) ? null : reader.GetString(12),
            LeaseUntil: reader.IsDBNull(13) ? null : FromTicks(reader.GetInt64(13)),
            CancelRequested: reader.GetInt64(14) != 0,
            Metadata: reader.IsDBNull(15) ? null : (byte[])reader.GetValue(15)
        );
    }
}
