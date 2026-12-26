namespace PulseSharp;

/// <summary>Sets the name an event is saved under, so you can rename the class later.</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class EventNameAttribute : Attribute
{
    /// <summary>Sets the name, for example <c>sale-completed</c>.</summary>
    public EventNameAttribute(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>The name the event is saved under.</summary>
    public string Name { get; }
}
