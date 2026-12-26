# Stores

A **store** is where PulseSharp keeps events, handler cursors and jobs. You choose one when you set up PulseSharp.

| Store | Package | Use it for |
|---|---|---|
| In-memory | `PulseSharp.Testing` (`UseInMemory()`) | Tests only. Everything is lost when the app stops. |
| SQLite | `PulseSharp.Sqlite` | Desktop, mobile and small server apps. Events and jobs survive a restart. |
| PostgreSQL | `PulseSharp.PostgreSql` | Servers, including several app instances sharing one database. |

## SQLite

```bash
dotnet add package PulseSharp.Sqlite --prerelease
```

```csharp
builder.Services.AddPulseSharp(pulse =>
{
    pulse.UseSqlite("pos.db");
    pulse.AddHandler<SaleCompleted, PrintReceipt>();
});
```

That is all. On start, PulseSharp creates its tables (and upgrades them in later versions). Every table name starts with `pulsesharp_`, so they can live in the same database file as your own tables.

**What a restart looks like:** each handler remembers its place in the whole history and in each stream. It reads on from there, however many events are stored, and events it already handled are not handled again. Jobs that were waiting, retrying or interrupted run as usual.

**Speed:** about 0.7 ms per emit on a normal SSD. Each emit is one fully durable write: a committed event survives even a power cut.

The connection string is a normal [Microsoft.Data.Sqlite connection string](https://learn.microsoft.com/dotnet/standard/data/sqlite/connection-strings). The store turns on SQLite's WAL mode for good read/write concurrency.

::: tip Where to put the file
For a desktop app, use a folder the user can write to, for example `Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "MyApp", "pulse.db")`.
:::

### Saving your data and the event together

Pass your own `SqliteTransaction`, and the event (or job) is saved in it. Both are committed together - or both are rolled back.

```csharp
await using var connection = new SqliteConnection("Data Source=pos.db");
await connection.OpenAsync(ct);
await using var transaction = (SqliteTransaction)await connection.BeginTransactionAsync(ct);

await SaveSale(connection, transaction, sale, ct);
await pulse.Emit(new SaleStream(sale.Id), new SaleCompleted(sale.Id, sale.Total), new EmitOptions { Transaction = transaction }, ct);

await transaction.CommitAsync(ct);
```

Handlers receive the event only after the commit. The transaction must belong to the same database file; a transaction from another provider throws `ArgumentException`.

## PostgreSQL

```bash
dotnet add package PulseSharp.PostgreSql --prerelease
```

```csharp
builder.Services.AddPulseSharp(pulse =>
{
    pulse.UsePostgreSql(builder.Configuration.GetConnectionString("Events")!);
    pulse.AddHandler<SaleCompleted, PrintReceipt>();
});
```

PulseSharp keeps its tables in their own schema, `pulsesharp` by default. Choose another name with the second argument, for example one schema per app sharing a database:

```csharp
pulse.UsePostgreSql(connectionString, schema: "billing_events");
```

On start, PulseSharp creates the schema and its tables, and upgrades them in later versions. The database user needs the right to create a schema, or must own a schema that you created. If your app may do neither, see [below](#an-app-that-may-not-create-tables). Event and job data is stored as `jsonb`, so you can read it with any SQL tool.

### An app that may not create tables

Some apps run with a database user that can only read and write rows, so someone who breaks into the app can't change or delete tables. Then a separate step creates PulseSharp's tables, with the user that owns them. Run it before the app starts, together with your own migrations:

```csharp
await PulseSharpPostgreSql.Migrate(ownerConnectionString, appRole: "shop_app");
```

`appRole` is the database user of the running app. It gets the rights PulseSharp needs, and no more. It can add events, but it can't change or delete saved ones. Tell the app not to create anything:

```csharp
pulse.UsePostgreSql(appConnectionString, migrateAtStart: false);
```

The app now only checks the version of the tables. If they are missing, too old or too new, it does not start, and the error says what to do. So with every new version of PulseSharp, run `Migrate` first and then update the app. Running it again when nothing changed does no harm.

::: details The rights, if you want to give them yourself
Leave out `appRole` and run this as the owner, after every `Migrate`:

```sql
GRANT USAGE ON SCHEMA pulsesharp TO shop_app;
GRANT SELECT ON pulsesharp.schema_versions TO shop_app;
GRANT SELECT, INSERT ON pulsesharp.events TO shop_app;
GRANT USAGE ON SEQUENCE pulsesharp.event_positions TO shop_app;
GRANT SELECT, INSERT, DELETE ON pulsesharp.incoming TO shop_app;
GRANT SELECT, INSERT, UPDATE ON pulsesharp.streams, pulsesharp.handlers, pulsesharp.sync_positions TO shop_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON pulsesharp.cursors, pulsesharp.jobs TO shop_app;

-- PostgreSQL 17 and later: lets the app clean up the incoming table
GRANT MAINTAIN ON pulsesharp.incoming TO shop_app;
```

Before PostgreSQL 17 there is no such right. PostgreSQL's own autovacuum cleans up instead, and its log shows a warning now and then: `permission denied to vacuum "incoming"`. You can ignore it.
:::

PulseSharp's tables do not use row-level security. If your own tables do, that is no problem: an event can be saved in the same transaction, see [Saving your data and the event together](#saving-your-data-and-the-event-together-1).

### Several app instances

Run as many instances of your app as you like against one database:

- **Events:** each handler is delivered by **one instance at a time**. That instance holds a lease on the handler and keeps renewing it. When it stops, another instance takes over at once; when it crashes, after 10 to 13 seconds. Different handlers can run on different instances.
- **Jobs:** every instance runs jobs. A job is claimed by exactly one instance (`FOR UPDATE SKIP LOCKED`), so instances never wait for each other.
- **Control:** `IPulseControl` works from any instance. A retry, skip or rewind is stored, and the instance that holds the handler applies it at once.
- **No waiting between instances:** when one instance saves an event, a job or a control change, the others are told at once (PostgreSQL `LISTEN/NOTIFY`, sent right after the commit), so their handlers and jobs start right away. Each instance keeps one extra connection open for this. If that connection drops, it reconnects on its own. Meanwhile, PulseSharp looks for new work every `Advanced.PollInterval`.
- **Almost no work when idle:** handlers and jobs wait to be told. In case a message gets lost, each instance sends one small query every 3 seconds for all its handlers and jobs together, however many there are. An app with 30 handlers and nothing to do used 0.24% of one processor core in PostgreSQL, and 2 connections.

### Saving your data and the event together

Pass your own `NpgsqlTransaction`; the event or job is saved in it and committed together with your data:

```csharp
await using var connection = await dataSource.OpenConnectionAsync(ct);
await using var transaction = await connection.BeginTransactionAsync(ct);

await SaveSale(connection, transaction, sale, ct);
await pulse.Emit(new SaleStream(sale.Id), new SaleCompleted(sale.Id, sale.Total), new EmitOptions { Transaction = transaction }, ct);

await transaction.CommitAsync(ct);
```

::: tip Several streams in one transaction
A transaction holds the streams it emitted to until it commits. Another save to **the same stream** waits for it; other streams do not. When one transaction emits to several streams, do it in the same order everywhere in your app, for example sale first, then stock. Two transactions that emit to the same two streams in opposite order can block each other, and PostgreSQL then stops one of them with a *deadlock detected* error.
:::

An event is handled a moment after your transaction commits, usually within 50 milliseconds. When the transaction stays open for longer than a second after the emit, it can take up to three more seconds.

### Many saves at the same time

Events of different streams are saved side by side. Give separate things their own stream (`"Sale-" + sale.Id`): without a stream name, all events of one type share one stream, and saves to it wait for each other.

A slow transaction in one part of your app, or of one customer, does not hold up the others. On one machine, 16 callers saved about 6,000 events per second one by one, and 40 callers with 10 milliseconds of other work in each transaction saved about 2,800 per second. `EmitAll` in groups of 100 saved about 33,000 per second.

To make that possible, PulseSharp first saves an event in a small table (`incoming`). A short transaction then moves it to `events` and gives it its place in the history. Your code does not notice this. When an app crashes in between, the next one moves the event.

## Keeping the database small

Events are kept forever. That is the safe choice: a handler you add or rewind later can still read every event. An event row is small, and with the indexes PulseSharp creates, reading new events stays fast as the table grows, so most apps never need to delete events.

Finished jobs are cleaned up for you: `Advanced.KeepFinishedJobs` (7 days by default).

## How data is stored

Events and jobs are stored as **JSON** (System.Text.Json, web defaults: camelCase). Additive changes to an event record - a new optional property - just work with old stored events.

To change the JSON settings, or for trimming and Native AOT, set `Advanced.JsonOptions`:

```csharp
[JsonSerializable(typeof(SaleCompleted))]
[JsonSerializable(typeof(ExportReport))]
internal partial class AppJson : JsonSerializerContext;

pulse.Advanced.JsonOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
{
    TypeInfoResolver = AppJson.Default
};
```

An event or job that can't be serialized fails at `Emit` / `Enqueue` - even with the in-memory test store - so you find out in your tests, not in production.
