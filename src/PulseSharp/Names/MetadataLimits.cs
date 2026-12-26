namespace PulseSharp.Names;

internal static class MetadataLimits
{
    public const int MaxKeys = 20;

    private const int MaxKeyLength = 100;
    private const int MaxValueLength = 500;

    public static void Require(IReadOnlyDictionary<string, string>? metadata, string parameterName)
    {
        if (FindProblem(metadata) is { } problem)
        {
            throw new ArgumentException(problem, parameterName);
        }
    }

    public static string? FindProblem(IReadOnlyDictionary<string, string>? metadata)
    {
        if (metadata is null)
        {
            return null;
        }

        if (metadata.Count > MaxKeys)
        {
            return $"The metadata has {metadata.Count} keys. At most {MaxKeys} are allowed.";
        }

        return metadata
            .Select(entry => FindProblem(entry.Key, entry.Value))
            .FirstOrDefault(problem => problem is not null);
    }

    private static string? FindProblem(string key, string? value)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return "A metadata key must not be empty.";
        }

        if (key.Length > MaxKeyLength)
        {
            return $"A metadata key has {key.Length} characters. At most {MaxKeyLength} are allowed.";
        }

        if (value is null)
        {
            return $"The metadata value of '{key}' is null. Leave the key out instead.";
        }

        if (value.Length > MaxValueLength)
        {
            return $"The metadata value of '{key}' has {value.Length} characters. At most {MaxValueLength} are allowed.";
        }

        return key.Contains('\0') || value.Contains('\0') ? "Metadata must not contain the character \\0." : null;
    }
}
