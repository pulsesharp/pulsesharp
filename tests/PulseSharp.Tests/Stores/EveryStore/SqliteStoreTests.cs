using PulseSharp.Sqlite;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class SqliteStoreTests : StoreTests
{
    private readonly TempDatabase _database = new();

    public SqliteStoreTests()
    {
        Store = new SqliteStore(_database.ConnectionString);
    }

    private protected override IPulseStore Store { get; }

    public override void Dispose()
    {
        _database.Dispose();
        base.Dispose();
    }
}
