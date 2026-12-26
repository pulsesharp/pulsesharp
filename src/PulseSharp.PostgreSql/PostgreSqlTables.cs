using System.Text.RegularExpressions;
using Npgsql;

namespace PulseSharp.PostgreSql;

internal static partial class PostgreSqlTables
{
    private const string UndefinedTable = "42P01";
    private const string InsufficientPrivilege = "42501";

    internal static (int Version, string Sql)[] Migrations(string schema)
    {
        return
        [
            (1, $"""
                CREATE TABLE "{schema}".events (
                    global_position BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    event_id UUID NOT NULL UNIQUE,
                    stream TEXT NOT NULL,
                    stream_position BIGINT NOT NULL,
                    event_name TEXT NOT NULL,
                    data JSONB NOT NULL,
                    origin TEXT NOT NULL,
                    emitted_at TIMESTAMPTZ NOT NULL,
                    UNIQUE (stream, stream_position)
                );
                CREATE INDEX events_by_name ON "{schema}".events (event_name, global_position);

                CREATE TABLE "{schema}".cursors (
                    handler_name TEXT NOT NULL,
                    stream TEXT NOT NULL,
                    position BIGINT NOT NULL,
                    state SMALLINT NOT NULL,
                    attempts INTEGER NOT NULL,
                    last_error TEXT NULL,
                    retry_at TIMESTAMPTZ NULL,
                    PRIMARY KEY (handler_name, stream)
                );

                CREATE TABLE "{schema}".handlers (
                    handler_name TEXT PRIMARY KEY,
                    lease_owner TEXT NULL,
                    lease_until TIMESTAMPTZ NULL,
                    revision BIGINT NOT NULL
                );

                CREATE TABLE "{schema}".jobs (
                    sequence BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    job_id UUID NOT NULL UNIQUE,
                    job_name TEXT NOT NULL,
                    data JSONB NOT NULL,
                    state SMALLINT NOT NULL,
                    attempts INTEGER NOT NULL,
                    done INTEGER NOT NULL,
                    total INTEGER NOT NULL,
                    last_error TEXT NULL,
                    enqueued_at TIMESTAMPTZ NOT NULL,
                    run_at TIMESTAMPTZ NOT NULL,
                    started_at TIMESTAMPTZ NULL,
                    finished_at TIMESTAMPTZ NULL,
                    lease_owner TEXT NULL,
                    lease_until TIMESTAMPTZ NULL,
                    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE
                );
                CREATE INDEX jobs_due ON "{schema}".jobs (state, run_at);
                """),
            (2, $"""
                CREATE INDEX events_by_origin ON "{schema}".events (origin, global_position);

                CREATE TABLE "{schema}".sync_positions (
                    remote TEXT NOT NULL,
                    direction SMALLINT NOT NULL,
                    position BIGINT NOT NULL,
                    PRIMARY KEY (remote, direction)
                );
                """),
            (3, $"""
                ALTER TABLE "{schema}".handlers ADD COLUMN position BIGINT NOT NULL DEFAULT 0;
                CREATE INDEX cursors_not_active ON "{schema}".cursors (handler_name, state, stream) WHERE state <> 0;
                """),
            (4, $"""
                ALTER TABLE "{schema}".events ALTER COLUMN global_position DROP IDENTITY;
                CREATE SEQUENCE "{schema}".event_positions OWNED BY "{schema}".events.global_position;
                SELECT setval('"{schema}".event_positions', COALESCE(MAX(global_position), 0) + 1, FALSE) FROM "{schema}".events;

                CREATE TABLE "{schema}".streams (
                    stream TEXT PRIMARY KEY,
                    position BIGINT NOT NULL
                );
                INSERT INTO "{schema}".streams (stream, position)
                SELECT stream, MAX(stream_position) FROM "{schema}".events GROUP BY stream;

                CREATE TABLE "{schema}".incoming (
                    sequence BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    event_id UUID NOT NULL,
                    stream TEXT NOT NULL,
                    stream_position BIGINT NOT NULL,
                    event_name TEXT NOT NULL,
                    data JSONB NOT NULL,
                    origin TEXT NOT NULL,
                    emitted_at TIMESTAMPTZ NOT NULL
                );
                """),
            (5, $"""
                DROP INDEX "{schema}".events_by_origin;
                DROP INDEX "{schema}".jobs_due;
                CREATE INDEX jobs_waiting ON "{schema}".jobs (run_at, sequence) WHERE state IN (0, 2);
                CREATE INDEX jobs_running ON "{schema}".jobs (lease_until) WHERE state = 1;
                """),
            (6, $"""
                ALTER TABLE "{schema}".events ADD COLUMN metadata JSONB NULL;
                ALTER TABLE "{schema}".incoming ADD COLUMN metadata JSONB NULL;
                ALTER TABLE "{schema}".jobs ADD COLUMN metadata JSONB NULL;
                """)
        ];
    }

    public static void RequireValidName(string schema)
    {
        if (!SchemaName().IsMatch(schema))
        {
            throw new ArgumentException("The schema name may contain only letters, digits and underscores, and must not start with a digit.", nameof(schema));
        }
    }

    public static async Task Apply(NpgsqlDataSource dataSource, string schema, string? appRole, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);

        await Execute(connection, $"SELECT pg_advisory_lock(hashtextextended('pulsesharp.migrations.{schema}', 0));", cancellationToken);

        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

            await Execute(connection, $"""
                DO $$ BEGIN IF to_regnamespace('"{schema}"') IS NULL THEN CREATE SCHEMA "{schema}"; END IF; END $$;
                CREATE TABLE IF NOT EXISTS "{schema}".schema_versions (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
                """, cancellationToken);

            var current = await CurrentVersion(connection, schema, cancellationToken);

            foreach (var (version, sql) in Migrations(schema).Where(migration => migration.Version > current))
            {
                await Execute(connection, sql, cancellationToken);
                await Execute(connection, $"INSERT INTO \"{schema}\".schema_versions (version) VALUES ({version});", cancellationToken);
            }

            if (appRole is not null)
            {
                await Execute(connection, Grants(schema, appRole, connection.PostgreSqlVersion), cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
        }
        finally
        {
            await Execute(connection, $"SELECT pg_advisory_unlock(hashtextextended('pulsesharp.migrations.{schema}', 0));", CancellationToken.None);
        }
    }

    public static async Task Check(NpgsqlDataSource dataSource, string schema, CancellationToken cancellationToken)
    {
        const string howToFix = "Run PulseSharpPostgreSql.Migrate with the owner of the tables before the app starts.";

        var neededVersion = Migrations(schema)[^1].Version;
        int version;

        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);

            version = await CurrentVersion(connection, schema, cancellationToken);
        }
        catch (PostgresException exception) when (exception.SqlState is UndefinedTable or InsufficientPrivilege)
        {
            throw new InvalidOperationException(
                $"PulseSharp's tables are not in the schema '{schema}', or this database user may not use them. {howToFix} Pass this user as appRole.",
                exception
            );
        }

        if (version < neededVersion)
        {
            throw new InvalidOperationException(
                $"PulseSharp's tables in the schema '{schema}' have version {version}, and this app needs version {neededVersion}. {howToFix}"
            );
        }

        if (version > neededVersion)
        {
            throw new InvalidOperationException(
                $"PulseSharp's tables in the schema '{schema}' have version {version}, and this app only knows version {neededVersion}. " +
                "Update the PulseSharp packages of this app."
            );
        }
    }

    private static string Grants(string schema, string appRole, Version serverVersion)
    {
        var cleanUp = serverVersion.Major >= 17 ? ", MAINTAIN" : string.Empty;
        var role = $"\"{appRole.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";

        return $"""
            GRANT USAGE ON SCHEMA "{schema}" TO {role};
            GRANT SELECT ON "{schema}".schema_versions TO {role};
            GRANT SELECT, INSERT ON "{schema}".events TO {role};
            GRANT USAGE ON SEQUENCE "{schema}".event_positions TO {role};
            GRANT SELECT, INSERT, DELETE{cleanUp} ON "{schema}".incoming TO {role};
            GRANT SELECT, INSERT, UPDATE ON "{schema}".streams, "{schema}".handlers, "{schema}".sync_positions TO {role};
            GRANT SELECT, INSERT, UPDATE, DELETE ON "{schema}".cursors, "{schema}".jobs TO {role};
            """;
    }

    private static async Task<int> CurrentVersion(NpgsqlConnection connection, string schema, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand($"SELECT COALESCE(MAX(version), 0) FROM \"{schema}\".schema_versions;", connection);

        return (int)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task Execute(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 0;

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_]{0,62}$")]
    private static partial Regex SchemaName();
}
