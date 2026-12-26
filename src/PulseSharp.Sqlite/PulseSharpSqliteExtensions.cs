using PulseSharp.Sqlite;

namespace PulseSharp;

/// <summary>Adds SQLite to PulseSharp.</summary>
public static class PulseSharpSqliteExtensions
{
    /// <summary>Keeps everything in a SQLite file.</summary>
    /// <param name="database">A file name such as <c>app.db</c>, or a connection string.</param>
    public static PulseSharpBuilder UseSqlite(this PulseSharpBuilder pulse, string database)
    {
        ArgumentNullException.ThrowIfNull(pulse);

        return pulse.UseStore(new SqliteStore(database));
    }
}
