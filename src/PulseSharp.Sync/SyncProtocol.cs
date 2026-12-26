using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Sync;

internal static class SyncProtocol
{
    public const int Version = 1;
    public const string ProtocolHeader = "X-PulseSharp-Protocol";
    public const string NodeHeader = "X-PulseSharp-Node";
    public const string KeyHeader = "X-PulseSharp-Key";
}

internal sealed record SyncEvent(
    Guid Id,
    string Stream,
    string Name,
    JsonElement Data,
    string Origin,
    DateTimeOffset EmittedAt,
    long Position,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] IReadOnlyDictionary<string, string>? Metadata = null
)
{
    public static SyncEvent From(StoredEvent storedEvent)
    {
        using var document = JsonDocument.Parse(storedEvent.Data);

        return new SyncEvent(
            storedEvent.EventId,
            storedEvent.Stream,
            storedEvent.EventName,
            document.RootElement.Clone(),
            storedEvent.Origin,
            storedEvent.EmittedAt,
            storedEvent.GlobalPosition,
            storedEvent.Metadata is null ? null : MetadataJson.Read(storedEvent.Metadata)
        );
    }

    public NewEvent ToNewEvent()
    {
        return new NewEvent(Id, Stream, Name, Encoding.UTF8.GetBytes(Data.GetRawText()), Origin, EmittedAt, MetadataJson.Write(Metadata));
    }
}

internal sealed record PushRequest(IReadOnlyList<SyncEvent> Events);

internal sealed record PushResponse(int Accepted, int Duplicates, int Refused = 0);

internal sealed record PullResponse(IReadOnlyList<SyncEvent> Events, long Next, bool HasMore);

internal sealed record ServerInfo(int Protocol, string Node);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(PushRequest))]
[JsonSerializable(typeof(PushResponse))]
[JsonSerializable(typeof(PullResponse))]
[JsonSerializable(typeof(ServerInfo))]
internal sealed partial class SyncJson : JsonSerializerContext;
