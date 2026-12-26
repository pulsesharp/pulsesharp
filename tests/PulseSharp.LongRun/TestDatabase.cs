using Npgsql;

namespace PulseSharp.LongRun;

internal sealed class TestDatabase(string server) : IAsyncDisposable
{
    private const string Name = "pulsesharp_longrun";
    private const int MaxAttempts = 30;

    private const string CreateTables = """
        CREATE SCHEMA longrun;

        CREATE TABLE longrun.progress (
            handler TEXT NOT NULL,
            stream TEXT NOT NULL,
            position BIGINT NOT NULL,
            repeated INT NOT NULL DEFAULT 0,
            skipped INT NOT NULL DEFAULT 0,
            PRIMARY KEY (handler, stream)
        );

        CREATE TABLE longrun.shipped (event_id UUID PRIMARY KEY, times INT NOT NULL DEFAULT 1);
        CREATE TABLE longrun.invoices (invoice_id UUID PRIMARY KEY, times INT NOT NULL DEFAULT 1);
        """;

    public NpgsqlDataSource Connections { get; } = NpgsqlDataSource.Create(ConnectionString(server, 8));

    public void AddTo(PulseSharpBuilder pulse)
    {
        pulse.UsePostgreSql(ConnectionString(server, 12));
    }

    public async Task Create()
    {
        await Drop();
        await OnServer($"CREATE DATABASE {Name};");

        await using var command = Connections.CreateCommand(CreateTables);
        await command.ExecuteNonQueryAsync();
    }

    public Task Drop()
    {
        return OnServer($"DROP DATABASE IF EXISTS {Name} WITH (FORCE);");
    }

    public async Task TakeAway()
    {
        await OnServer($"ALTER DATABASE {Name} ALLOW_CONNECTIONS false;");
        await OnServer($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{Name}';");
    }

    public Task BringBack()
    {
        return OnServer($"ALTER DATABASE {Name} ALLOW_CONNECTIONS true;");
    }

    public Task<long> CountConnections()
    {
        return OnServer($"SELECT count(*) FROM pg_stat_activity WHERE datname = '{Name}';");
    }

    public Task<long> Size()
    {
        return OnServer($"SELECT pg_database_size('{Name}');");
    }

    public ValueTask DisposeAsync()
    {
        return Connections.DisposeAsync();
    }

    private async Task<long> OnServer(string sql)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await RunOnServer(sql);
            }
            catch (NpgsqlException) when (attempt < MaxAttempts)
            {
                await Task.Delay(TimeSpan.FromSeconds(1));
            }
        }
    }

    private async Task<long> RunOnServer(string sql)
    {
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(server) { Pooling = false }.ToString());
        await connection.OpenAsync();

        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 120;

        return await command.ExecuteScalarAsync() is long number ? number : 0;
    }

    private static string ConnectionString(string server, int maxConnections)
    {
        return new NpgsqlConnectionStringBuilder(server) { Database = Name, MaxPoolSize = maxConnections }.ToString();
    }
}
