using System.Diagnostics;

namespace PulseSharp.Tests;

internal static class TestApps
{
    public static Process Start(string project, IEnumerable<string> arguments)
    {
        var folder = AppContext.BaseDirectory.Replace("PulseSharp.Tests", project, StringComparison.Ordinal);

        var start = new ProcessStartInfo(Path.Combine(folder, OperatingSystem.IsWindows() ? project + ".exe" : project))
        {
            RedirectStandardOutput = true
        };

        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        return Process.Start(start)!;
    }
}
