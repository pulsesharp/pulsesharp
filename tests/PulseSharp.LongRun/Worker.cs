using System.Globalization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace PulseSharp.LongRun;

internal static class Worker
{
    public const string NumbersPrefix = "numbers|";
    public const string LogPrefix = "log|";

    private static readonly TimeSpan ReportEvery = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CleanMemoryEvery = TimeSpan.FromMinutes(1);

    public static async Task Run(string name, TestDatabase database)
    {
        var waits = new WaitTimes();
        var builder = Host.CreateApplicationBuilder();

        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(new ConsoleLines());
        builder.Services.AddSingleton(database);
        builder.Services.AddSingleton(waits);

        builder.Services.AddPulseSharp(pulse =>
        {
            database.AddTo(pulse);
            pulse.Node = name;

            pulse.AddHandler<DocumentCreated, Ledger>();
            pulse.AddHandler<DocumentPaid, Ledger>();
            pulse.AddHandler<DocumentShipped, Ledger>();
            pulse.AddHandler<DocumentCreated, UnreliablePrinter>();
            pulse.AddHandler<DocumentPaid, UnreliablePrinter>();
            pulse.AddHandler<DocumentShipped, UnreliablePrinter>();
            pulse.AddHandler<DocumentShipped, ShippingList>();
            pulse.AddJobHandler<SendInvoice, SendInvoiceHandler>();
        });

        using var host = builder.Build();
        await host.StartAsync();

        using var stop = new CancellationTokenSource();
        var reporting = Report(host.Services.GetRequiredService<IPulseControl>(), waits, stop.Token);

        await StopWhenAsked();
        await stop.CancelAsync();

        await reporting;
        await host.StopAsync(CancellationToken.None);
    }

    private static async Task StopWhenAsked()
    {
        while (await Console.In.ReadLineAsync() is not (null or "stop"))
        {
        }
    }

    private static async Task Report(IPulseControl control, WaitTimes waits, CancellationToken stop)
    {
        var cleanMemoryAt = DateTime.UtcNow + CleanMemoryEvery;
        long liveMemory = 0;

        while (!stop.IsCancellationRequested)
        {
            await Task.WhenAny(Task.Delay(ReportEvery, CancellationToken.None), Task.Delay(Timeout.Infinite, stop));

            if (DateTime.UtcNow >= cleanMemoryAt)
            {
                GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);

                liveMemory = GC.GetTotalMemory(forceFullCollection: true);
                cleanMemoryAt = DateTime.UtcNow + CleanMemoryEvery;
            }

            var retried = await RetryWhatStopped(control);

            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{NumbersPrefix}{waits.TakeText()}|{liveMemory}|{retried}"));
        }
    }

    private static async Task<int> RetryWhatStopped(IPulseControl control)
    {
        try
        {
            return await control.RetryFailed();
        }
        catch (Exception exception) when (exception is Npgsql.NpgsqlException or TimeoutException or IOException)
        {
            return 0;
        }
    }

    private sealed class ConsoleLines : ILoggerProvider, ILogger
    {
        public ILogger CreateLogger(string categoryName)
        {
            return this;
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
        {
            return null;
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return logLevel >= LogLevel.Error;
        }

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
            {
                Console.WriteLine($"{LogPrefix}{formatter(state, exception)} {exception?.GetType().Name}: {exception?.Message}".ReplaceLineEndings(" "));
            }
        }

        public void Dispose()
        {
        }
    }
}
