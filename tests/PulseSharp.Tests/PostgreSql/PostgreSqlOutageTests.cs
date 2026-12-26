using System.Collections.Concurrent;
using Npgsql;

namespace PulseSharp.Tests;

public sealed class PostgreSqlOutageTests : IDisposable
{
    private readonly TempSchema _server = TempSchema.CreateOrSkip();
    private readonly string _database = $"pulsesharp_outage_{Guid.NewGuid():N}";
    private readonly string _connectionString;

    public PostgreSqlOutageTests()
    {
        _connectionString = new NpgsqlConnectionStringBuilder(_server.ConnectionString) { Database = _database }.ConnectionString;
        OnServer($"CREATE DATABASE {_database};");
    }

    [Fact]
    public async Task EmitFailsWhileTheDatabaseIsGone()
    {
        await using var app = await StartApp([], []);
        StopTheDatabase();

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => app.Pulse.Emit(new SaleCompleted(1)));
    }

    [Fact]
    public async Task TheAppCarriesOnByItselfAfterTheDatabaseWasGoneForAWhile()
    {
        var handled = new ConcurrentQueue<int>();
        var imported = new ConcurrentQueue<string>();
        await using var app = await StartApp(handled, imported);
        await app.Pulse.Emit(new SaleCompleted(1));
        await Eventually.True(() => handled.Contains(1), "the first sale is handled");
        StopTheDatabase();
        await Task.Delay(TimeSpan.FromSeconds(2));

        StartTheDatabase();

        await app.Pulse.Emit(new SaleCompleted(2));
        await app.Pulse.Enqueue(new ImportProducts("prices.csv"));
        await Eventually.True(() => handled.Contains(2) && imported.Contains("prices.csv"), "the app handles new work again");
        Assert.Equal([1, 2], handled.Distinct().Order());
    }

    public void Dispose()
    {
        NpgsqlConnection.ClearAllPools();
        OnServer($"DROP DATABASE IF EXISTS {_database} WITH (FORCE);");
    }

    private Task<TestHost> StartApp(ConcurrentQueue<int> handled, ConcurrentQueue<string> imported)
    {
        return TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_connectionString);

            pulse.On<SaleCompleted>("sales", (sale, _, _) =>
            {
                handled.Enqueue(sale.Number);

                return Task.CompletedTask;
            });

            pulse.OnJob<ImportProducts>((job, _, _) =>
            {
                imported.Enqueue(job.File);

                return Task.CompletedTask;
            });
        });
    }

    private void StopTheDatabase()
    {
        OnServer($"ALTER DATABASE {_database} ALLOW_CONNECTIONS false;");
        OnServer($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{_database}';");
    }

    private void StartTheDatabase()
    {
        OnServer($"ALTER DATABASE {_database} ALLOW_CONNECTIONS true;");
    }

    private void OnServer(string sql)
    {
        using var connection = new NpgsqlConnection(_server.ConnectionString);
        connection.Open();

        using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 0;

        command.ExecuteNonQuery();
    }
}
