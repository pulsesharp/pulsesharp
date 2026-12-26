using Microsoft.Extensions.Logging;

namespace PulseSharp.Sync.Server;

internal static partial class Log
{
    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "Node {Node} sent {Count} events for streams it may not write, for example '{Stream}'. They were refused and the node's other events were saved. This node may write streams starting with: {Allowed}. Change this with server.PushStreams."
    )]
    public static partial void PushRefused(ILogger logger, string node, int count, string stream, string allowed);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Warning,
        Message = "Node {Node} sent {Count} events that can't be saved. They were refused and the node's other events were saved. A stream may have {MaxStream} characters, an event name {MaxName}, and metadata {MaxKeys} keys. No text may contain the character \\0."
    )]
    public static partial void NotSavable(ILogger logger, string node, int count, int maxStream, int maxName, int maxKeys);

    [LoggerMessage(
        EventId = 4003,
        Level = LogLevel.Warning,
        Message = "Node {Node} sent events with metadata, and the metadata was not saved. Say what to save with server.PushMetadata. This is logged once."
    )]
    public static partial void MetadataNotSaved(ILogger logger, string node);
}
