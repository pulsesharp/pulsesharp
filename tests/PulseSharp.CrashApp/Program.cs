using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp;

var store = args[0];
var stuckOn = int.Parse(args[^1], System.Globalization.CultureInfo.InvariantCulture);

var builder = Host.CreateApplicationBuilder();
builder.Logging.ClearProviders();
builder.Services.AddPulseSharp(pulse =>
{
    if (store == "sqlite")
    {
        pulse.UseSqlite(args[1]);
    }
    else
    {
        pulse.UsePostgreSql(args[1], args[2]);
    }

    pulse.Node = "crash-app";
    pulse.Advanced.PollInterval = TimeSpan.FromMilliseconds(50);

    pulse.On<SaleCompleted>("recorder", async (sale, _, cancellationToken) =>
    {
        if (sale.Number == stuckOn)
        {
            Console.WriteLine($"stuck {sale.Number}");

            await Task.Delay(Timeout.Infinite, cancellationToken);
        }

        Console.WriteLine($"handled {sale.Number}");
    });

    pulse.OnJob<ImportProducts>(async (_, context, cancellationToken) =>
    {
        Console.WriteLine($"job started {context.Attempt}");

        await Task.Delay(Timeout.Infinite, cancellationToken);
    });
});

await builder.Build().RunAsync();

internal sealed record SaleCompleted(int Number);

internal sealed record ImportProducts(string File);
