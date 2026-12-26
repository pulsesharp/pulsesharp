using System.Data.Common;
using Npgsql;
using NpgsqlTypes;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.PostgreSql;

internal sealed partial class PostgreSqlStore : IListeningStore, IAsyncDisposable
{
    private const int MaxChannelLength = 63;
    private const int MinSendBufferSize = 32 * 1024;
    private static readonly TimeSpan ReconnectDelay = TimeSpan.FromSeconds(5);

    private readonly NpgsqlDataSource _dataSource;
    private readonly string _schema;
    private readonly bool _migrateAtStart;
    private readonly string _notifyChannel;
    private readonly string _listenConnectionString;

    private readonly string _eventsTable;
    private readonly string _incomingTable;
    private readonly string _streamsTable;
    private readonly string _cursorsTable;
    private readonly string _handlersTable;
    private readonly string _jobsTable;
    private readonly string _jobColumns;

    private readonly IncomingEventsMover _incomingEventsMover;
    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private volatile bool _schemaReady;
    private volatile bool _isListening;

    public PostgreSqlStore(string connectionString, string schema = "pulsesharp", bool migrateAtStart = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        PostgreSqlTables.RequireValidName(schema);

        var builder = new NpgsqlSlimDataSourceBuilder(connectionString);
        builder.EnableArrays();
        builder.ConnectionStringBuilder.NoResetOnClose = true;
        builder.ConnectionStringBuilder.WriteBufferSize = Math.Max(builder.ConnectionStringBuilder.WriteBufferSize, MinSendBufferSize);

        _dataSource = builder.Build();
        _schema = schema;
        _migrateAtStart = migrateAtStart;
        _eventsTable = $"\"{schema}\".events";
        _incomingTable = $"\"{schema}\".incoming";
        _streamsTable = $"\"{schema}\".streams";
        _cursorsTable = $"\"{schema}\".cursors";
        _handlersTable = $"\"{schema}\".handlers";
        _jobsTable = $"\"{schema}\".jobs";

        _jobColumns =
            "job_id, job_name, convert_to(data::text, 'UTF8'), state, attempts, done, total, last_error, enqueued_at, run_at, " +
            "started_at, finished_at, lease_owner, lease_until, cancel_requested, convert_to(metadata::text, 'UTF8')";

        var channel = $"pulsesharp_{schema}";

        _notifyChannel = channel.Length > MaxChannelLength ? channel[..MaxChannelLength] : channel;
        _listenConnectionString = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false, KeepAlive = 30 }.ToString();
        _incomingEventsMover = new IncomingEventsMover(MoveIncomingEvents);
    }

    public bool IsListening => _isListening;

    public Task Initialize(CancellationToken cancellationToken)
    {
        return EnsureSchema(cancellationToken);
    }

    public async Task ListenForChanges(Action changed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(changed);

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = new NpgsqlConnection(_listenConnectionString);
                connection.Notification += (_, _) => changed();

                await connection.OpenAsync(cancellationToken);

                await using (var listen = new NpgsqlCommand($"LISTEN \"{_notifyChannel}\";", connection))
                {
                    await listen.ExecuteNonQueryAsync(cancellationToken);
                }

                _isListening = true;

                changed();

                while (true)
                {
                    await connection.WaitAsync(cancellationToken);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception) when (exception is NpgsqlException or System.Net.Sockets.SocketException or IOException or TimeoutException)
            {
                _isListening = false;

                try
                {
                    await Task.Delay(ReconnectDelay, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await UiThread.Leave();

        await _incomingEventsMover.DisposeAsync();

        _schemaLock.Dispose();

        await _dataSource.DisposeAsync();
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
                await (_migrateAtStart
                    ? PostgreSqlTables.Apply(_dataSource, _schema, appRole: null, cancellationToken)
                    : PostgreSqlTables.Check(_dataSource, _schema, cancellationToken));

                _schemaReady = true;
            }
        }
        finally
        {
            _schemaLock.Release();
        }
    }

    private async Task<int> Execute(string sql, Action<NpgsqlCommand> addValues, CancellationToken cancellationToken)
    {
        await using var command = await CreateCommand(sql, cancellationToken);

        addValues(command);

        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<NpgsqlCommand> CreateCommand(string sql, CancellationToken cancellationToken)
    {
        await EnsureSchema(cancellationToken);

        return _dataSource.CreateCommand(sql);
    }

    private NpgsqlCommand CreateCommand(NpgsqlTransaction? callerTransaction, string sql)
    {
        return callerTransaction is null ? _dataSource.CreateCommand(sql) : new NpgsqlCommand(sql, callerTransaction.Connection, callerTransaction);
    }

    private NpgsqlBatchCommand CreateNotifyCommand()
    {
        var notify = new NpgsqlBatchCommand("SELECT pg_notify($1, '');");

        notify.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        notify.Parameters[0].Value = _notifyChannel;

        return notify;
    }

    private static NpgsqlTransaction RequireNpgsqlTransaction(DbTransaction transaction)
    {
        if (transaction is NpgsqlTransaction { Connection: not null } npgsql)
        {
            return npgsql;
        }

        throw new ArgumentException(
            "The PostgreSQL store can only join an Npgsql transaction on an open connection to the same database.",
            nameof(transaction)
        );
    }

    private static object ValueOrDbNull(object? value)
    {
        return value ?? DBNull.Value;
    }
}
