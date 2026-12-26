using System.Security.Claims;

namespace PulseSharp.Sync.Server;

/// <summary>Which devices may sync, and what they may send and receive.</summary>
public sealed class SyncServerOptions
{
    private readonly Dictionary<string, AllowedNode> _nodes = new(StringComparer.Ordinal);
    private Func<string, IReadOnlyList<string>>? _pullStreamsOfNode;
    private Func<string, IReadOnlyList<string>>? _pushStreamsOfNode;
    private bool _allowsAnyPushStream;

    /// <summary>The most events in one request. The default is 1000.</summary>
    public int MaxBatchSize { get; set; } = 1000;

    internal IReadOnlyCollection<AllowedNode> Nodes => _nodes.Values;

    internal Func<ClaimsPrincipal, string?>? NodeFromUser { get; private set; }

    internal Func<string, IReadOnlyDictionary<string, string>, IReadOnlyDictionary<string, string>?>? MetadataOfPushedEvent { get; private set; }

    internal bool PushIsConfigured => _allowsAnyPushStream || _pushStreamsOfNode is not null;

    /// <summary>Lets a device sync with a key.</summary>
    /// <param name="node">The <c>pulse.Node</c> of the device.</param>
    /// <param name="pullStreams">The starts of the stream names it may receive. None means all.</param>
    public SyncServerOptions AllowNode(string node, string apiKey, params string[] pullStreams)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(node);
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        ArgumentNullException.ThrowIfNull(pullStreams);

        if (pullStreams.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("A stream prefix must not be empty.", nameof(pullStreams));
        }

        if (!_nodes.TryAdd(node, new AllowedNode(node, apiKey, pullStreams)))
        {
            throw new ArgumentException($"The node '{node}' is allowed twice.", nameof(node));
        }

        return this;
    }

    /// <summary>Lets signed-in users sync. Return the device name, or <see langword="null"/> to refuse.</summary>
    public SyncServerOptions NodeFrom(Func<ClaimsPrincipal, string?> node)
    {
        ArgumentNullException.ThrowIfNull(node);
        NodeFromUser = node;

        return this;
    }

    /// <summary>Limits what each device may receive, by the start of the stream name. An empty list means nothing.</summary>
    public SyncServerOptions PullStreams(Func<string, IReadOnlyList<string>> allowedStreams)
    {
        ArgumentNullException.ThrowIfNull(allowedStreams);
        _pullStreamsOfNode = allowedStreams;

        return this;
    }

    /// <summary>Limits what each device may send, by the start of the stream name. Other events are refused.</summary>
    public SyncServerOptions PushStreams(Func<string, IReadOnlyList<string>> allowedStreams)
    {
        ArgumentNullException.ThrowIfNull(allowedStreams);
        _pushStreamsOfNode = allowedStreams;

        return this;
    }

    /// <summary>Lets every device send to every stream. Only for devices you trust completely.</summary>
    public SyncServerOptions PushAnyStream()
    {
        _allowsAnyPushStream = true;

        return this;
    }

    /// <summary>Says which metadata the events of a device are saved with. Without this, metadata from devices is not saved.</summary>
    /// <param name="metadata">Gets the device name and the metadata it sent, which can be anything.</param>
    public SyncServerOptions PushMetadata(Func<string, IReadOnlyDictionary<string, string>, IReadOnlyDictionary<string, string>?> metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        MetadataOfPushedEvent = metadata;

        return this;
    }

    internal IReadOnlyList<string>? PushStreamsFor(string node)
    {
        return _allowsAnyPushStream ? null : _pushStreamsOfNode!(node);
    }

    internal IReadOnlyList<string>? PullStreamsFor(string node)
    {
        if (_nodes.TryGetValue(node, out var allowed) && allowed.PullStreams.Count > 0)
        {
            return allowed.PullStreams;
        }

        return _pullStreamsOfNode?.Invoke(node);
    }

    internal sealed record AllowedNode(string Node, string ApiKey, IReadOnlyList<string> PullStreams);
}
