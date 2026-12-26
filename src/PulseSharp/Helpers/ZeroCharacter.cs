namespace PulseSharp.Helpers;

internal static class ZeroCharacter
{
    private static ReadOnlySpan<byte> InJson => "\\u0000"u8;

    public static bool IsIn(ReadOnlySpan<byte> json)
    {
        var next = json.IndexOf(InJson);

        while (next >= 0)
        {
            if (CountBackslashesBefore(json, next) % 2 == 0)
            {
                return true;
            }

            var after = next + InJson.Length;
            var found = json[after..].IndexOf(InJson);

            next = found < 0 ? -1 : after + found;
        }

        return false;
    }

    public static string MakeVisible(string text)
    {
        return text.Replace("\0", "\\0", StringComparison.Ordinal);
    }

    private static int CountBackslashesBefore(ReadOnlySpan<byte> json, int position)
    {
        var count = 0;

        while (count < position && json[position - count - 1] == '\\')
        {
            count++;
        }

        return count;
    }
}
