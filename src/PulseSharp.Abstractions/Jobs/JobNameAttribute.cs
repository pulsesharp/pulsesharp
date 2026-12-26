namespace PulseSharp;

/// <summary>Sets the name a job is saved under, so you can rename the class later.</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class JobNameAttribute : Attribute
{
    /// <summary>Sets the name, for example <c>import-products</c>.</summary>
    public JobNameAttribute(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>The name the job is saved under.</summary>
    public string Name { get; }
}
