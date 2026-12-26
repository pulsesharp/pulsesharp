namespace PulseSharp.Handlers;

internal sealed class KnownStreams
{
    private readonly Dictionary<string, StreamQueue> _streams = new(StringComparer.Ordinal);

    public int Count => _streams.Count;

    public bool Contains(string name)
    {
        return _streams.ContainsKey(name);
    }

    public StreamQueue GetOrAdd(string name)
    {
        if (!_streams.TryGetValue(name, out var stream))
        {
            stream = new StreamQueue(name);
            _streams.Add(name, stream);
        }

        return stream;
    }

    public void ForgetStreams(Func<StreamQueue, bool> isIdle)
    {
        foreach (var stream in _streams.Values.Where(isIdle))
        {
            _streams.Remove(stream.Name);
        }
    }

    public void Clear()
    {
        _streams.Clear();
    }
}
