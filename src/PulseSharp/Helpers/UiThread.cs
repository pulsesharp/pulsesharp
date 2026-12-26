using System.Runtime.CompilerServices;

namespace PulseSharp.Helpers;

internal static class UiThread
{
    public static ConfiguredTaskAwaitable Leave()
    {
        var isOnUiThread = SynchronizationContext.Current is not null || TaskScheduler.Current != TaskScheduler.Default;

        return Task.CompletedTask.ConfigureAwait(isOnUiThread ? ConfigureAwaitOptions.ForceYielding : ConfigureAwaitOptions.None);
    }
}
