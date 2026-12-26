using PulseSharp.PostgreSql;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class PostgreSqlStoreTests : StoreTests
{
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();

    public PostgreSqlStoreTests()
    {
        Store = new PostgreSqlStore(_schema.ConnectionString, _schema.Name);
    }

    private protected override IPulseStore Store { get; }

    public override void Dispose()
    {
        ((PostgreSqlStore)Store).DisposeAsync().AsTask().GetAwaiter().GetResult();
        _schema.Dispose();
        base.Dispose();
    }
}
