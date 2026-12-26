using System.Diagnostics;
using Npgsql;
using NpgsqlTypes;

namespace PulseSharp.LongRun;

internal sealed record Check(string Name, bool Passed, string Detail);

internal sealed class Proof(TestDatabase database, Traffic traffic)
{
    private static readonly TimeSpan MaxTimeToCatchUp = TimeSpan.FromMinutes(15);
    private static readonly string[] HandlersOfEveryEvent = [nameof(Ledger), nameof(UnreliablePrinter)];

    public async Task<TimeSpan> WaitUntilEverythingIsHandled()
    {
        var clock = Stopwatch.StartNew();

        while (clock.Elapsed < MaxTimeToCatchUp && await CountUnhandled() > 0)
        {
            await Task.Delay(TimeSpan.FromSeconds(1));
        }

        return clock.Elapsed;
    }

    public async Task<IReadOnlyList<Check>> CheckEverything()
    {
        var unhandled = await CountUnhandled();
        var skipped = await Read("SELECT sum(skipped)::bigint FROM longrun.progress;");
        var repeated = await Read("SELECT sum(repeated)::bigint FROM longrun.progress;");
        var events = await Read("SELECT count(*) FROM pulsesharp.events;");
        var positions = await Read("SELECT sum(position)::bigint FROM pulsesharp.streams;");
        var stopped = await Read("SELECT count(*) FROM pulsesharp.cursors WHERE state = 2;");
        var stored = await ReadStreams();
        var missing = traffic.Positions.Count(confirmed => stored.GetValueOrDefault(confirmed.Key) < confirmed.Value);
        var tooMany = stored.Count(stream => stream.Value != Traffic.EventsPerDocument && !traffic.Uncertain.ContainsKey(stream.Key));
        var invoices = await CountMissingInvoices();

        return
        [
            new Check("Every confirmed event is in the database", missing == 0, $"{traffic.SavedEvents:N0} events confirmed, {missing:N0} streams with a missing event"),
            new Check("No event was saved twice or after a rollback", tooMany == 0, $"{tooMany:N0} of {stored.Count:N0} streams have a wrong number of events; {traffic.Uncertain.Count:N0} were interrupted by an outage and not checked"),
            new Check("Every stream has all its events", events == positions, $"{events:N0} events stored, {positions:N0} expected from the positions"),
            new Check("Every handler handled every event", unhandled == 0, $"{unhandled:N0} not handled"),
            new Check("No handler skipped an event", skipped == 0, $"{skipped:N0} skipped"),
            new Check("Every confirmed job ran", invoices == 0, $"{traffic.Invoices.Count:N0} jobs confirmed, {invoices:N0} did not run"),
            new Check("No stream is left stopped", stopped == 0, $"{stopped:N0} stopped; {repeated:N0} events were handled again after a crash, outage or retry")
        ];
    }

    public async Task<long> CountUnhandled()
    {
        var unhandled = await Read("SELECT count(*) FROM pulsesharp.incoming;");

        unhandled += await Read("SELECT count(*) FROM pulsesharp.jobs WHERE state IN (0, 1, 2);");

        foreach (var handler in HandlersOfEveryEvent)
        {
            unhandled += await Read("""
                SELECT COALESCE(sum(stream.position - COALESCE(progress.position, 0)), 0)::bigint
                FROM pulsesharp.streams AS stream
                LEFT JOIN longrun.progress AS progress ON progress.handler = $1 AND progress.stream = stream.stream
                WHERE progress.position IS DISTINCT FROM stream.position AND stream.position > 0;
                """, handler);
        }

        unhandled += await Read("""
            SELECT count(*) FROM pulsesharp.events AS event
            WHERE event_name = $1 AND NOT EXISTS (SELECT 1 FROM longrun.shipped WHERE shipped.event_id = event.event_id);
            """, nameof(DocumentShipped));

        return unhandled;
    }

    private async Task<IReadOnlyDictionary<string, long>> ReadStreams()
    {
        var stored = new Dictionary<string, long>(StringComparer.Ordinal);

        await using var command = database.Connections.CreateCommand("SELECT stream, position FROM pulsesharp.streams;");
        await using var reader = await command.ExecuteReaderAsync();

        while (await reader.ReadAsync())
        {
            stored[reader.GetString(0)] = reader.GetInt64(1);
        }

        return stored;
    }

    private async Task<long> CountMissingInvoices()
    {
        var sent = new HashSet<Guid>();

        await using var command = database.Connections.CreateCommand("SELECT invoice_id FROM longrun.invoices;");
        await using var reader = await command.ExecuteReaderAsync();

        while (await reader.ReadAsync())
        {
            sent.Add(reader.GetGuid(0));
        }

        return traffic.Invoices.Keys.Count(invoiceId => !sent.Contains(invoiceId));
    }

    private async Task<long> Read(string sql, string? value = null)
    {
        await using var command = database.Connections.CreateCommand(sql);
        command.CommandTimeout = 300;

        if (value is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

            command.Parameters[0].Value = value;
        }

        return await command.ExecuteScalarAsync() is long number ? number : 0;
    }
}
