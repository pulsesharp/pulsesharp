using PulseSharp.PostgreSql;
using PulseSharp.Stores;

namespace PulseSharp.Tests;

public sealed class PostgreSqlStoreWithoutOwnerRightsTests : StoreTests
{
    private readonly TempSchema _schema = TempSchema.CreateOrSkip();
    private readonly TempAppRole _app;

    public PostgreSqlStoreWithoutOwnerRightsTests()
    {
        _app = new TempAppRole(_schema);

        PulseSharpPostgreSql.Migrate(_schema.ConnectionString, _schema.Name, _app.Name).GetAwaiter().GetResult();

        Store = new PostgreSqlStore(_app.ConnectionString, _schema.Name, migrateAtStart: false);
    }

    private protected override IPulseStore Store { get; }

    public override void Dispose()
    {
        ((PostgreSqlStore)Store).DisposeAsync().AsTask().GetAwaiter().GetResult();
        _app.Dispose();
        _schema.Dispose();
        base.Dispose();
    }
}
