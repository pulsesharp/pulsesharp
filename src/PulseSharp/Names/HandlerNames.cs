using System.Reflection;

namespace PulseSharp.Names;

internal static class HandlerNames
{
    public static string NameOf(Type handlerType)
    {
        return handlerType.GetCustomAttribute<HandlerNameAttribute>()?.Name ?? handlerType.Name;
    }
}
