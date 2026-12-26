using PulseSharp.PostgreSql;

namespace PulseSharp;

/// <summary>Adds PostgreSQL to PulseSharp.</summary>
public static class PulseSharpPostgreSqlExtensions
{
    /// <summary>Keeps everything in PostgreSQL. Several app instances can share the database.</summary>
    /// <param name="migrateAtStart">Whether the app creates and upgrades the tables. If not, run <see cref="PulseSharpPostgreSql.Migrate"/> first.</param>
    public static PulseSharpBuilder UsePostgreSql(
        this PulseSharpBuilder pulse,
        string connectionString,
        string schema = "pulsesharp",
        bool migrateAtStart = true
    )
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.UseStore(new PostgreSqlStore(connectionString, schema, migrateAtStart));
    }
}
