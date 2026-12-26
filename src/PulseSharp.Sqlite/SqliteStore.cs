using System.Data.Common;
using Microsoft.Data.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Sqlite;

internal sealed partial class SqliteStore : IPulseStore
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private volatile bool _schemaReady;

    public SqliteStore(string database)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(database);

        _connectionString = database.Contains('=', StringComparison.Ordinal)
            ? database
            : new SqliteConnectionStringBuilder { DataSource = database }.ToString();
    }

    public Task Initialize(CancellationToken cancellationToken)
    {
        return EnsureSchema(cancellationToken);
    }

    private async Task EnsureSchema(CancellationToken cancellationToken)
    {
        if (_schemaReady)
        {
            return;
        }

        await _schemaLock.WaitAsync(cancellationToken);

        try
        {
            if (!_schemaReady)
            {
                await using var connection = new SqliteConnection(_connectionString);
                await connection.OpenAsync(cancellationToken);

                await SqliteTables.Apply(connection, cancellationToken);

                _schemaReady = true;
            }
        }
        finally
        {
            _schemaLock.Release();
        }
    }

    private async Task<SqliteConnection> OpenConnection(CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);

        return connection;
    }

    private async Task<int> Execute(string sql, Action<SqliteCommand> addParameters, CancellationToken cancellationToken)
    {
        await using var connection = await OpenConnection(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = sql;

        addParameters(command);

        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static string AddList(SqliteCommand command, IEnumerable<string> values)
    {
        return string.Join(", ", values.Select(value => AddNext(command, value)));
    }

    private static string AddNext(SqliteCommand command, object value)
    {
        var placeholder = $"${command.Parameters.Count + 1}";

        command.Parameters.Add(placeholder, SqliteType.Text).Value = value;

        return placeholder;
    }

    private static SqliteTransaction RequireSqliteTransaction(DbTransaction transaction)
    {
        if (transaction is SqliteTransaction { Connection: not null } sqlite)
        {
            return sqlite;
        }

        throw new ArgumentException(
            "The SQLite store can only join a Microsoft.Data.Sqlite transaction on an open connection to the same database.",
            nameof(transaction)
        );
    }

    private static object ValueOrDbNull(object? value)
    {
        return value ?? DBNull.Value;
    }

    private static object TicksOrDbNull(DateTimeOffset? value)
    {
        return value is { } time ? time.UtcTicks : DBNull.Value;
    }

    private static DateTimeOffset FromTicks(long utcTicks)
    {
        return new DateTimeOffset(utcTicks, TimeSpan.Zero);
    }
}
