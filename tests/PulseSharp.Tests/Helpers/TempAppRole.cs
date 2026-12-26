using Npgsql;

namespace PulseSharp.Tests;

internal sealed class TempAppRole : IDisposable
{
    private readonly TempSchema _schema;

    public TempAppRole(TempSchema schema)
    {
        _schema = schema;

        var password = Guid.NewGuid().ToString("N");

        Run($"CREATE ROLE \"{Name}\" LOGIN PASSWORD '{password}';");

        ConnectionString = new NpgsqlConnectionStringBuilder(schema.ConnectionString) { Username = Name, Password = password }.ToString();
    }

    public string Name { get; } = $"App-{Guid.NewGuid():N}";

    public string ConnectionString { get; }

    public void Dispose()
    {
        Run($"DROP OWNED BY \"{Name}\"; DROP ROLE \"{Name}\";");
    }

    private void Run(string sql)
    {
        using var connection = new NpgsqlConnection(_schema.ConnectionString);
        connection.Open();

        using var command = new NpgsqlCommand(sql, connection);
        command.ExecuteNonQuery();
    }
}
