namespace PulseSharp;

/// <summary>Sets the name a handler's progress is saved under, so you can rename the class later.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class HandlerNameAttribute : Attribute
{
    /// <summary>Sets the name, for example <c>update-stock</c>.</summary>
    public HandlerNameAttribute(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>The name of the handler.</summary>
    public string Name { get; }
}
