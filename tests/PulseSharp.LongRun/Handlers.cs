using Npgsql;
using NpgsqlTypes;

namespace PulseSharp.LongRun;

internal sealed class Ledger(TestDatabase database, WaitTimes waits) : IEventHandler<DocumentCreated>, IEventHandler<DocumentPaid>, IEventHandler<DocumentShipped>
{
    public Task Handle(DocumentCreated created, EventContext context, CancellationToken cancellationToken)
    {
        return Write(context, cancellationToken);
    }

    public Task Handle(DocumentPaid paid, EventContext context, CancellationToken cancellationToken)
    {
        return Write(context, cancellationToken);
    }

    public Task Handle(DocumentShipped shipped, EventContext context, CancellationToken cancellationToken)
    {
        return Write(context, cancellationToken);
    }

    private async Task Write(EventContext context, CancellationToken cancellationToken)
    {
        await Progress.Write(database, context, cancellationToken);

        waits.Add(DateTimeOffset.UtcNow - context.EmittedAt);
    }
}

internal sealed class UnreliablePrinter(TestDatabase database) : IEventHandler<DocumentCreated>, IEventHandler<DocumentPaid>, IEventHandler<DocumentShipped>
{
    private const double FailureRate = 0.01;

    public Task Handle(DocumentCreated created, EventContext context, CancellationToken cancellationToken)
    {
        return Print(context, cancellationToken);
    }

    public Task Handle(DocumentPaid paid, EventContext context, CancellationToken cancellationToken)
    {
        return Print(context, cancellationToken);
    }

    public Task Handle(DocumentShipped shipped, EventContext context, CancellationToken cancellationToken)
    {
        return Print(context, cancellationToken);
    }

    private Task Print(EventContext context, CancellationToken cancellationToken)
    {
        if (Random.Shared.NextDouble() < FailureRate)
        {
            throw new InvalidOperationException("The printer is out of paper (on purpose).");
        }

        return Progress.Write(database, context, cancellationToken);
    }
}

internal sealed class ShippingList(TestDatabase database) : IEventHandler<DocumentShipped>
{
    public async Task Handle(DocumentShipped shipped, EventContext context, CancellationToken cancellationToken)
    {
        await using var command = database.Connections.CreateCommand("""
            INSERT INTO longrun.shipped AS known (event_id) VALUES ($1)
            ON CONFLICT (event_id) DO UPDATE SET times = known.times + 1;
            """);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });

        command.Parameters[0].Value = context.EventId;

        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}

internal sealed class SendInvoiceHandler(TestDatabase database) : IJobHandler<SendInvoice>
{
    private const double FailureRate = 0.01;

    public async Task Handle(SendInvoice job, JobContext context, CancellationToken cancellationToken)
    {
        await Task.Delay(Random.Shared.Next(50, 500), cancellationToken);

        if (Random.Shared.NextDouble() < FailureRate)
        {
            throw new InvalidOperationException("The mail server is busy (on purpose).");
        }

        await using var command = database.Connections.CreateCommand("""
            INSERT INTO longrun.invoices AS known (invoice_id) VALUES ($1)
            ON CONFLICT (invoice_id) DO UPDATE SET times = known.times + 1;
            """);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid });

        command.Parameters[0].Value = job.InvoiceId;

        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}

internal static class Progress
{
    public static async Task Write(TestDatabase database, EventContext context, CancellationToken cancellationToken)
    {
        await using var command = database.Connections.CreateCommand("""
            INSERT INTO longrun.progress AS known (handler, stream, position, skipped)
            VALUES ($1, $2, $3, CASE WHEN $3 > 1 THEN 1 ELSE 0 END)
            ON CONFLICT (handler, stream) DO UPDATE SET
                position = GREATEST(known.position, $3),
                repeated = known.repeated + CASE WHEN $3 <= known.position THEN 1 ELSE 0 END,
                skipped = known.skipped + CASE WHEN $3 > known.position + 1 THEN 1 ELSE 0 END;
            """);

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint });

        command.Parameters[0].Value = context.HandlerName;
        command.Parameters[1].Value = context.Stream;
        command.Parameters[2].Value = context.StreamPosition;

        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
