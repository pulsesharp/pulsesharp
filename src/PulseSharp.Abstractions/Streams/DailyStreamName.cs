using System.Globalization;

namespace PulseSharp;

/// <summary>A stream that starts again every day, such as <c>Settings-2026-01-31</c>.</summary>
public abstract record DailyStreamName(DateOnly Date) : StreamName
{
    /// <summary>The part before the date, for example <c>Settings</c>.</summary>
    protected abstract string Category { get; }

    /// <summary>The stream name with its date.</summary>
    public sealed override string Value()
    {
        return string.Concat(Category, "-", Date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
    }
}
