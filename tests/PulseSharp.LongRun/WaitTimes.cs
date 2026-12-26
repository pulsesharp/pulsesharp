namespace PulseSharp.LongRun;

internal sealed class WaitTimes
{
    private static readonly int[] StepsInMilliseconds = [5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 30_000, 60_000, 120_000, 300_000, int.MaxValue];

    private readonly long[] _counts = new long[StepsInMilliseconds.Length];

    public long Total => _counts.Sum();

    public void Add(TimeSpan wait)
    {
        var step = Array.FindIndex(StepsInMilliseconds, limit => wait.TotalMilliseconds <= limit);

        Interlocked.Increment(ref _counts[step]);
    }

    public void Add(string text)
    {
        var counts = text.Split(',').Select(long.Parse).ToArray();

        for (var step = 0; step < counts.Length; step++)
        {
            Interlocked.Add(ref _counts[step], counts[step]);
        }
    }

    public void Add(WaitTimes other)
    {
        Add(other.ToString());
    }

    public string Describe(double share)
    {
        var limit = Within(share);

        return limit == int.MaxValue ? $"more than {StepsInMilliseconds[^2]:N0} ms" : $"{limit:N0} ms";
    }

    public string TakeText()
    {
        return string.Join(',', Enumerable.Range(0, _counts.Length).Select(step => Interlocked.Exchange(ref _counts[step], 0)));
    }

    public override string ToString()
    {
        return string.Join(',', _counts);
    }

    private int Within(double share)
    {
        var wanted = (long)Math.Ceiling(Total * share);
        long seen = 0;

        for (var step = 0; step < _counts.Length; step++)
        {
            seen += _counts[step];

            if (seen >= wanted)
            {
                return StepsInMilliseconds[step];
            }
        }

        return 0;
    }
}
