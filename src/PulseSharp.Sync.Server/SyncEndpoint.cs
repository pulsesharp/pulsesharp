using System.Collections.ObjectModel;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;
using PulseSharp.Names;
using PulseSharp.Stores;

namespace PulseSharp.Sync.Server;

internal sealed class SyncEndpoint(SyncServerOptions options, IPulseStore store, Func<string> serverNode, ILogger logger)
{
    private const int DefaultPullSize = 200;

    private int _toldThatMetadataIsNotSaved;

    public Task Info(HttpContext context)
    {
        return context.Response.WriteAsJsonAsync(new ServerInfo(SyncProtocol.Version, serverNode()), SyncJson.Default.ServerInfo);
    }

    public async Task Push(HttpContext context)
    {
        var caller = Identify(context);

        if (caller.Refusal is not null)
        {
            await Refuse(context, caller.Status, caller.Refusal);

            return;
        }

        var request = await ReadPushRequest(context);

        if (request?.Events is null)
        {
            await Refuse(context, StatusCodes.Status400BadRequest, "The request body is not a valid push request.");

            return;
        }

        if (request.Events.Count > options.MaxBatchSize)
        {
            await Refuse(context, StatusCodes.Status400BadRequest, $"A request may carry at most {options.MaxBatchSize} events.");

            return;
        }

        if (FindInvalidEvent(request.Events) is { } invalidEvent)
        {
            await Refuse(context, StatusCodes.Status400BadRequest, $"Event {invalidEvent.Id} has no valid stream or name.");

            return;
        }

        if (request.Events.FirstOrDefault(syncEvent => syncEvent.Origin != caller.Node) is { } foreignEvent)
        {
            await Refuse(
                context,
                StatusCodes.Status403Forbidden,
                $"Node '{caller.Node}' may only send its own events, but event {foreignEvent.Id} comes from '{foreignEvent.Origin}'."
            );

            return;
        }

        var allowedEvents = KeepAllowedEvents(request.Events, caller);
        var savedCount = await Save(allowedEvents, caller.Node!, context.RequestAborted);
        var response = new PushResponse(savedCount, allowedEvents.Count - savedCount, request.Events.Count - allowedEvents.Count);

        await context.Response.WriteAsJsonAsync(response, SyncJson.Default.PushResponse);
    }

    public async Task Pull(HttpContext context)
    {
        var caller = Identify(context);

        if (caller.Refusal is not null)
        {
            await Refuse(context, caller.Status, caller.Refusal);

            return;
        }

        var query = context.Request.Query;

        var isValid = TryReadNumber(query["after"], 0, out var afterPosition)
            & TryReadNumber(query["max"], DefaultPullSize, out var maxCount);

        if (!isValid || afterPosition < 0 || maxCount < 1)
        {
            await Refuse(context, StatusCodes.Status400BadRequest, "after must be 0 or more, and max 1 or more.");

            return;
        }

        var requestedPrefixes = query["stream"].Where(prefix => !string.IsNullOrWhiteSpace(prefix)).Select(prefix => prefix!).ToList();
        var allowedPrefixes = options.PullStreamsFor(caller.Node!);

        if (allowedPrefixes is not null && requestedPrefixes.FirstOrDefault(prefix => !StartsWithAny(prefix, allowedPrefixes)) is { } refusedPrefix)
        {
            await Refuse(context, StatusCodes.Status403Forbidden, $"Node '{caller.Node}' may not receive streams starting with '{refusedPrefix}'.");

            return;
        }

        var page = new EventPage([], afterPosition, HasMore: false);

        if (allowedPrefixes is not { Count: 0 })
        {
            var prefixes = requestedPrefixes.Count > 0 ? requestedPrefixes : allowedPrefixes ?? [];
            var syncQuery = new SyncQuery(afterPosition, null, caller.Node, prefixes, (int)Math.Min(maxCount, options.MaxBatchSize));

            page = await store.ReadForSync(syncQuery, context.RequestAborted);
        }

        var events = page.Events.Select(SyncEvent.From).ToList();

        await context.Response
            .WriteAsJsonAsync(new PullResponse(events, page.ReadTo, page.HasMore), SyncJson.Default.PullResponse);
    }

    private static async Task<PushRequest?> ReadPushRequest(HttpContext context)
    {
        try
        {
            return await context.Request.ReadFromJsonAsync(SyncJson.Default.PushRequest, context.RequestAborted);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static SyncEvent? FindInvalidEvent(IReadOnlyList<SyncEvent> events)
    {
        return events.FirstOrDefault(syncEvent => string.IsNullOrWhiteSpace(syncEvent.Stream) || string.IsNullOrWhiteSpace(syncEvent.Name));
    }

    private IReadOnlyList<SyncEvent> KeepAllowedEvents(IReadOnlyList<SyncEvent> events, Caller caller)
    {
        var savableEvents = events.Where(CanBeSaved).ToList();

        if (savableEvents.Count < events.Count)
        {
            Log.NotSavable(logger, caller.Node!, events.Count - savableEvents.Count, NameLimits.MaxStreamLength, NameLimits.MaxNameLength, MetadataLimits.MaxKeys);
        }

        if (options.PushStreamsFor(caller.Node!) is not { } allowedPrefixes)
        {
            return savableEvents;
        }

        var allowedEvents = savableEvents.Where(syncEvent => StartsWithAny(syncEvent.Stream, allowedPrefixes)).ToList();
        var refusedCount = savableEvents.Count - allowedEvents.Count;

        if (refusedCount > 0)
        {
            var firstRefused = savableEvents.First(syncEvent => !StartsWithAny(syncEvent.Stream, allowedPrefixes));

            Log.PushRefused(logger, caller.Node!, refusedCount, firstRefused.Stream, string.Join(", ", allowedPrefixes));
        }

        return allowedEvents;
    }

    private static bool CanBeSaved(SyncEvent syncEvent)
    {
        return syncEvent.Stream.Length <= NameLimits.MaxStreamLength
            && syncEvent.Name.Length <= NameLimits.MaxNameLength
            && MetadataLimits.FindProblem(syncEvent.Metadata) is null
            && !syncEvent.Stream.Contains('\0')
            && !syncEvent.Name.Contains('\0')
            && !ZeroCharacter.IsIn(JsonMarshal.GetRawUtf8Value(syncEvent.Data));
    }

    private async Task<int> Save(IReadOnlyList<SyncEvent> events, string node, CancellationToken cancellationToken)
    {
        if (events.Count == 0)
        {
            return 0;
        }

        var newEvents = events
            .Select(syncEvent => syncEvent with { Metadata = MetadataToSave(syncEvent, node) })
            .Select(syncEvent => syncEvent.ToNewEvent())
            .ToList();

        return await store.AppendReplicated(newEvents, cancellationToken);
    }

    private IReadOnlyDictionary<string, string>? MetadataToSave(SyncEvent syncEvent, string node)
    {
        if (options.MetadataOfPushedEvent is not { } metadataOf)
        {
            if (syncEvent.Metadata is { Count: > 0 } && Interlocked.Exchange(ref _toldThatMetadataIsNotSaved, 1) == 0)
            {
                Log.MetadataNotSaved(logger, node);
            }

            return null;
        }

        var metadata = metadataOf(node, syncEvent.Metadata ?? ReadOnlyDictionary<string, string>.Empty);

        MetadataLimits.Require(metadata, nameof(SyncServerOptions.PushMetadata));

        return metadata;
    }

    private static bool StartsWithAny(string stream, IReadOnlyList<string> prefixes)
    {
        return prefixes.Any(prefix => stream.StartsWith(prefix, StringComparison.Ordinal));
    }

    private Caller Identify(HttpContext context)
    {
        var headers = context.Request.Headers;

        if (headers[SyncProtocol.ProtocolHeader] != SyncProtocol.Version.ToString(CultureInfo.InvariantCulture))
        {
            return Caller.Refused(StatusCodes.Status400BadRequest,
                $"This server speaks sync protocol {SyncProtocol.Version}. Use the same PulseSharp version on both sides.");
        }

        string? node;
        var key = headers[SyncProtocol.KeyHeader].ToString();

        if (key.Length > 0)
        {
            node = NodeWithKey(key);

            if (node is null)
            {
                return Caller.Refused(StatusCodes.Status401Unauthorized, "The sync key is not known to this server.");
            }
        }
        else
        {
            node = context.User.Identity?.IsAuthenticated == true ? options.NodeFromUser?.Invoke(context.User) : null;

            if (string.IsNullOrWhiteSpace(node))
            {
                return Caller.Refused(StatusCodes.Status401Unauthorized,
                    "Send the node's sync key, or sign in as a node that may sync.");
            }
        }

        var claimed = headers[SyncProtocol.NodeHeader].ToString();

        if (claimed.Length > 0 && !string.Equals(claimed, node, StringComparison.Ordinal))
        {
            return Caller.Refused(StatusCodes.Status403Forbidden,
                $"These credentials belong to node '{node}', but the app calls itself '{claimed}'. Check pulse.Node.");
        }

        return new Caller(node, StatusCodes.Status200OK, null);
    }

    private string? NodeWithKey(string key)
    {
        var given = Encoding.UTF8.GetBytes(key);
        string? found = null;

        foreach (var allowed in options.Nodes)
        {
            if (CryptographicOperations.FixedTimeEquals(given, Encoding.UTF8.GetBytes(allowed.ApiKey)))
            {
                found = allowed.Node;
            }
        }

        return found;
    }

    private static bool TryReadNumber(string? text, long fallback, out long value)
    {
        if (string.IsNullOrEmpty(text))
        {
            value = fallback;

            return true;
        }

        return long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out value);
    }

    private static Task Refuse(HttpContext context, int status, string reason)
    {
        context.Response.StatusCode = status;
        context.Response.ContentType = "text/plain; charset=utf-8";

        return context.Response.WriteAsync(reason, context.RequestAborted);
    }

    private sealed record Caller(string? Node, int Status, string? Refusal)
    {
        public static Caller Refused(int status, string reason)
        {
            return new Caller(null, status, reason);
        }
    }
}
