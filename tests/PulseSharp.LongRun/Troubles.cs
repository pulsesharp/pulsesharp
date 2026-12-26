using Npgsql;
using NpgsqlTypes;

namespace PulseSharp.LongRun;

internal sealed record Trouble(string Name, Func<Task> Happen, bool ErrorsAreExpected = false, bool RestartsAWorker = false);

internal sealed class Troubles(Traffic traffic, TestDatabase database, WorkerPair workers, int floodSize)
{
    public IReadOnlyList<Trouble> All => [
        new("calm", () => Task.CompletedTask),
        new("a big import", () => traffic.Flood(floodSize)),
        new("an app is killed", KillTheBusyWorker, RestartsAWorker: true),
        new("an app is stopped and started again", RestartTheBusyWorker, RestartsAWorker: true),
        new("a transaction stays open for 40 s", LeaveATransactionOpen),
        new("the database is gone for 20 s", () => TakeAwayTheDatabase(TimeSpan.FromSeconds(20)), ErrorsAreExpected: true)
    ];

    private async Task KillTheBusyWorker()
    {
        var name = await FindBusyWorker();

        await workers.Of(name).Kill();
        await Task.Delay(TimeSpan.FromSeconds(5));

        workers.StartAgain(name);
    }

    private async Task RestartTheBusyWorker()
    {
        var name = await FindBusyWorker();

        await workers.Of(name).Stop();

        workers.StartAgain(name);
    }

    private async Task<string> FindBusyWorker()
    {
        await using var command = database.Connections.CreateCommand("SELECT lease_owner FROM pulsesharp.handlers WHERE handler_name = $1;");

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });

        command.Parameters[0].Value = nameof(Ledger);

        return await command.ExecuteScalarAsync() is string workerId ? workerId.Split(':')[0] : WorkerPair.Names[0];
    }

    private async Task TakeAwayTheDatabase(TimeSpan time)
    {
        await database.TakeAway();

        try
        {
            await Task.Delay(time);
        }
        finally
        {
            await database.BringBack();
        }
    }

    private async Task LeaveATransactionOpen()
    {
        await using var connection = await database.Connections.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();

        await traffic.SaveAndWait(transaction, TimeSpan.FromSeconds(40));
        await transaction.CommitAsync();
    }
}
