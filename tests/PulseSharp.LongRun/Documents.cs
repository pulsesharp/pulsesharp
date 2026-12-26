namespace PulseSharp.LongRun;

internal sealed record DocumentCreated(string Text);

internal sealed record DocumentPaid(decimal Amount);

internal sealed record DocumentShipped(string Address);

internal sealed record SendInvoice(Guid InvoiceId);
