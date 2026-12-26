using System.Globalization;

namespace PulseSharp.LongRun;

internal sealed record LongRunOptions(int Minutes, int DocumentsPerSecond, TimeSpan TroubleEvery, int FloodSize, string Server, string Folder)
{
    private const string LocalServer = "Host=localhost;Port=55432;Username=pulsesharp;Password=pulsesharp;Database=pulsesharp_tests";

    public static LongRunOptions From(string[] args)
    {
        return new LongRunOptions(
            Number(args, "--minutes", 180),
            Number(args, "--documents", 30),
            TimeSpan.FromSeconds(Number(args, "--trouble-every", 120)),
            Number(args, "--flood", 200_000),
            Text(args, "--server") ?? Environment.GetEnvironmentVariable("PULSESHARP_TEST_POSTGRES") ?? LocalServer,
            Text(args, "--folder") ?? Path.Combine("artifacts", "long-run")
        );
    }

    private static int Number(string[] args, string name, int fallback)
    {
        return Text(args, name) is { } text ? int.Parse(text, CultureInfo.InvariantCulture) : fallback;
    }

    private static string? Text(string[] args, string name)
    {
        var index = Array.IndexOf(args, name);

        return index >= 0 && index + 1 < args.Length ? args[index + 1] : null;
    }
}
