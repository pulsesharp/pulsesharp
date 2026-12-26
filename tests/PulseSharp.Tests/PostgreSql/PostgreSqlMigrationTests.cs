using System.Collections.Concurrent;
using Npgsql;
using PulseSharp.PostgreSql;

namespace PulseSharp.Tests;

public sealed class PostgreSqlMigrationTests : IDisposable
{
    private static readonly CancellationToken None = CancellationToken.None;
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();
    private readonly TempAppRole _app;

    public PostgreSqlMigrationTests()
    {
        _app = new TempAppRole(_schema);
    }

    public void Dispose()
    {
        _app.Dispose();
        _schema.Dispose();
    }

    [Fact]
    public async Task AnAppHandlesEventsAndJobsOfAnotherInstanceAtOnce()
    {
        await Migrate();
        var handled = new ConcurrentQueue<string>();
        await using var worker = await StartApp(handled);
        await using var web = await TestHost.Start(pulse => pulse.UsePostgreSql(_app.ConnectionString, _schema.Name, migrateAtStart: false));

        await web.Pulse.Emit("Sale-1", new SaleCompleted(7));
        await web.Pulse.Enqueue(new ImportProducts("prices.csv"));

        await Eventually.True(() => handled.Count == 2, "the event and the job arrive long before the next poll");
        Assert.Equal(["job prices.csv", "sale 7 in Sale-1"], handled.Order());
    }

    [Fact]
    public async Task AnEventIsSavedInATransactionThatUsesRowLevelSecurity()
    {
        await Migrate();
        await CreateSalesTableWithRowLevelSecurity();
        var handled = new ConcurrentQueue<string>();
        await using var app = await StartApp(handled);
        await using var connection = await Open(_app.ConnectionString);
        await using var transaction = await connection.BeginTransactionAsync();
        await Execute(connection, "SELECT set_config('app.tenant_id', '1042', true);");
        await Execute(connection, $"INSERT INTO \"{_schema.Name}\".sales (tenant_id, number) VALUES ('1042', 7);");
        await app.Pulse.Emit("1042/Sale-1", new SaleCompleted(7), new EmitOptions { Transaction = transaction });

        await transaction.CommitAsync();

        await Eventually.True(() => handled.Count == 1, "the event is handled long before the next poll");
        Assert.Equal(["sale 7 in 1042/Sale-1"], handled);
    }

    [Fact]
    public async Task TheAppCannotChangeOrDeleteSavedEvents()
    {
        await Migrate();
        await using var connection = await Open(_app.ConnectionString);

        var deleting = await Assert.ThrowsAsync<PostgresException>(() => Execute(connection, $"DELETE FROM \"{_schema.Name}\".events;"));
        var changing = await Assert.ThrowsAsync<PostgresException>(() => Execute(connection, $"UPDATE \"{_schema.Name}\".events SET data = '{{}}';"));

        Assert.Equal("42501", deleting.SqlState);
        Assert.Equal("42501", changing.SqlState);
    }

    [Fact]
    public async Task AnAppDoesNotStartWithoutTheTables()
    {
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => StartApp([]));

        Assert.Contains("PulseSharpPostgreSql.Migrate", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAppDoesNotStartWhenItMayNotUseTheTables()
    {
        await PulseSharpPostgreSql.Migrate(_schema.ConnectionString, _schema.Name);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => StartApp([]));

        Assert.Contains("appRole", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("DELETE FROM \"{0}\".schema_versions WHERE version = (SELECT MAX(version) FROM \"{0}\".schema_versions);", "Migrate")]
    [InlineData("INSERT INTO \"{0}\".schema_versions (version) VALUES (1000);", "Update the PulseSharp packages")]
    public async Task AnAppDoesNotStartWithTablesOfAnotherVersion(string change, string advice)
    {
        await Migrate();
        await using var owner = await Open(_schema.ConnectionString);
        await Execute(owner, change.Replace("{0}", _schema.Name, StringComparison.Ordinal));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => StartApp([]));

        Assert.Contains(advice, error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ManyMigrationsAtTheSameTimeLeaveOneSetOfTables()
    {
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Migrate()));

        await using var store = new PostgreSqlStore(_app.ConnectionString, _schema.Name, migrateAtStart: false);
        await store.Initialize(None);
    }

    [Fact]
    public async Task AnOwnerOfTheSchemaNeedsNoRightsOnTheDatabase()
    {
        await using var admin = await Open(_schema.ConnectionString);
        await Execute(admin, $"CREATE SCHEMA \"{_schema.Name}\" AUTHORIZATION \"{_app.Name}\";");

        await PulseSharpPostgreSql.Migrate(_app.ConnectionString, _schema.Name);

        await using var store = new PostgreSqlStore(_app.ConnectionString, _schema.Name, migrateAtStart: false);
        await store.Initialize(None);
    }

    [Theory]
    [InlineData("", "pulsesharp", null)]
    [InlineData("Host=localhost", "no-good", null)]
    [InlineData("Host=localhost", "pulsesharp", " ")]
    public async Task MigrateRefusesWrongNames(string connectionString, string schema, string? appRole)
    {
        await Assert.ThrowsAnyAsync<ArgumentException>(() => PulseSharpPostgreSql.Migrate(connectionString, schema, appRole));
    }

    private Task Migrate()
    {
        return PulseSharpPostgreSql.Migrate(_schema.ConnectionString, _schema.Name, _app.Name);
    }

    private Task<TestHost> StartApp(ConcurrentQueue<string> handled)
    {
        return TestHost.Start(pulse =>
        {
            pulse.UsePostgreSql(_app.ConnectionString, _schema.Name, migrateAtStart: false);
            pulse.Advanced.PollInterval = TimeSpan.FromSeconds(30);

            pulse.On<SaleCompleted>("sales", (sale, context, _) =>
            {
                handled.Enqueue($"sale {sale.Number} in {context.Stream}");

                return Task.CompletedTask;
            });

            pulse.OnJob<ImportProducts>((job, _, _) =>
            {
                handled.Enqueue($"job {job.File}");

                return Task.CompletedTask;
            });
        });
    }

    private async Task CreateSalesTableWithRowLevelSecurity()
    {
        await using var owner = await Open(_schema.ConnectionString);

        await Execute(owner, $"""
            CREATE TABLE "{_schema.Name}".sales (tenant_id TEXT NOT NULL, number INTEGER NOT NULL);
            ALTER TABLE "{_schema.Name}".sales ENABLE ROW LEVEL SECURITY;
            CREATE POLICY own_tenant ON "{_schema.Name}".sales USING (tenant_id = current_setting('app.tenant_id', true));
            GRANT SELECT, INSERT ON "{_schema.Name}".sales TO "{_app.Name}";
            """);
    }

    private static async Task<NpgsqlConnection> Open(string connectionString)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();

        return connection;
    }

    private static async Task Execute(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);

        await command.ExecuteNonQueryAsync();
    }
}
