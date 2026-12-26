using Npgsql;
using PulseSharp.Helpers;
using PulseSharp.PostgreSql;

namespace PulseSharp;

/// <summary>Prepares a PostgreSQL database for an app that may not change tables itself.</summary>
public static class PulseSharpPostgreSql
{
    /// <summary>Creates or upgrades the tables. Run it before the app starts with <c>migrateAtStart: false</c>.</summary>
    /// <param name="connectionString">The connection of the user that owns the tables.</param>
    /// <param name="appRole">The database user of the app. It gets only the rights it needs.</param>
    public static async Task Migrate(
        string connectionString,
        string schema = "pulsesharp",
        string? appRole = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        PostgreSqlTables.RequireValidName(schema);

        if (appRole is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(appRole);
        }

        await UiThread.Leave();

        await using var dataSource = new NpgsqlSlimDataSourceBuilder(connectionString).Build();

        await PostgreSqlTables.Apply(dataSource, schema, appRole, cancellationToken);
    }
}
