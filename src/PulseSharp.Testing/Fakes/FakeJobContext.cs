using System.Collections.ObjectModel;

namespace PulseSharp.Testing;

/// <summary>A <see cref="JobContext"/> for tests that remembers the reported progress.</summary>
public class FakeJobContext : JobContext
{
    private readonly Lock _lock = new();
    private readonly List<(int Done, int Total)> _progress = [];

    /// <summary>Creates the context.</summary>
    public FakeJobContext(string jobName = "test-job", int attempt = 1, IReadOnlyDictionary<string, string>? metadata = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(jobName);
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        JobName = jobName;
        Attempt = attempt;
        Metadata = metadata ?? ReadOnlyDictionary<string, string>.Empty;
    }

    public override Guid JobId { get; } = Guid.NewGuid();

    public override string JobName { get; }

    public override IReadOnlyDictionary<string, string> Metadata { get; }

    public override int Attempt { get; }

    /// <summary>Every progress report, in order.</summary>
    public IReadOnlyList<(int Done, int Total)> Progress
    {
        get
        {
            lock (_lock)
            {
                return _progress.ToList();
            }
        }
    }

    /// <summary>The last progress report, or <see langword="null"/>.</summary>
    public (int Done, int Total)? LastProgress
    {
        get
        {
            lock (_lock)
            {
                return _progress.Count == 0 ? null : _progress[^1];
            }
        }
    }

    /// <summary>Remembers the progress.</summary>
    public override Task Report(int done, int total, CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            _progress.Add((done, total));
        }

        return Task.CompletedTask;
    }
}
