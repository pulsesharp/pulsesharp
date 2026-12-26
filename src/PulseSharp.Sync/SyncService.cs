using System.Globalization;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PulseSharp.Helpers;
using PulseSharp.Stores;

namespace PulseSharp.Sync;

internal sealed class SyncService : BackgroundService, IPulseSync
{
    private const int MaxWaitingCount = 100_000;
    private static readonly TimeSpan MaxWaitAfterFailure = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan BurstDelay = TimeSpan.FromMilliseconds(100);

    private readonly SyncOptions _options;
    private readonly Func<string> _node;
    private readonly IPulseStore _store;
    private readonly TimeProvider _time;
    private readonly WakeUpSignal _signal;
    private readonly ILogger _logger;
    private readonly HttpClient _http;

    private readonly SemaphoreSlim _syncLock = new(1, 1);
    private string? _serverNode;
    private int _failuresInARow;

    private readonly Lock _statusLock = new();
    private volatile SyncStatus _status = new(false, null, null);

    public SyncService(SyncOptions options, Func<string> node, IPulseStore store, TimeProvider time, WakeUpSignal signal, ILogger logger)
    {
        _options = options;
        _node = node;
        _store = store;
        _time = time;
        _signal = signal;
        _logger = logger;

        var handler = options.HttpHandler ?? new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(5) };

        _http = new HttpClient(handler, disposeHandler: options.HttpHandler is null)
        {
            BaseAddress = WithTrailingSlash(options.Server!),
            Timeout = TimeSpan.FromSeconds(30)
        };
    }

    public SyncStatus Status => _status;

    public event Action<SyncStatus>? StatusChanged;

    private string AddressKey => $"address:{_options.Server}";

    public async Task<SyncStatus> SyncNow(CancellationToken cancellationToken = default)
    {
        await UiThread.Leave();

        await _syncLock.WaitAsync(cancellationToken);

        try
        {
            await PushAndPull(cancellationToken);

            return _status;
        }
        finally
        {
            _syncLock.Release();
        }
    }

    public override void Dispose()
    {
        _http.Dispose();
        _syncLock.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await UiThread.Leave();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var wakeUp = _signal.Next;

                await SyncNow(stoppingToken);
                await WaitForNextSync(wakeUp, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
        }
    }

    private async Task WaitForNextSync(Task wakeUp, CancellationToken stoppingToken)
    {
        using var stopTimer = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var timer = Task.Delay(TimeUntilNextSync(), _time, stopTimer.Token);

        while (true)
        {
            if (await Task.WhenAny(timer, wakeUp) == timer)
            {
                stoppingToken.ThrowIfCancellationRequested();

                return;
            }

            wakeUp = _signal.Next;

            if (await HasEventsToSend(stoppingToken))
            {
                await Task.Delay(BurstDelay, _time, stoppingToken);
                await stopTimer.CancelAsync();

                return;
            }
        }
    }

    private async Task<bool> HasEventsToSend(CancellationToken cancellationToken)
    {
        var waiting = await CountWaitingEvents(cancellationToken);

        if (waiting is { } count)
        {
            ChangeStatus(current => current with { Waiting = count });
        }

        return _failuresInARow == 0 && _options.Push && waiting > 0;
    }

    private async Task PushAndPull(CancellationToken cancellationToken)
    {
        var failure = await TryPushAndPull(cancellationToken);

        if (failure is null)
        {
            if (_failuresInARow > 0)
            {
                Log.SyncRecovered(_logger, _options.Server!);
            }

            _failuresInARow = 0;

            await PublishStatus(new SyncStatus(true, _time.GetUtcNow(), null), cancellationToken);

            return;
        }

        _failuresInARow++;

        if (_failuresInARow == 1)
        {
            Log.SyncFailed(_logger, _options.Server!, failure.Message);
        }

        await PublishStatus(_status with { Online = false, LastError = failure.Message }, cancellationToken);
    }

    private async Task<Exception?> TryPushAndPull(CancellationToken cancellationToken)
    {
        try
        {
            var serverNode = _serverNode ??= await AskServerForItsNode(cancellationToken);

            var pushFailure = _options.Push
                ? await CatchFailure(() => PushAllEvents(serverNode, cancellationToken), cancellationToken)
                : null;

            var pullFailure = _options.Pull
                ? await CatchFailure(() => PullAllEvents(serverNode, cancellationToken), cancellationToken)
                : null;

            return pushFailure ?? pullFailure;
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            return exception;
        }
    }

    private async Task PublishStatus(SyncStatus status, CancellationToken cancellationToken)
    {
        var waiting = await CountWaitingEvents(cancellationToken);

        ChangeStatus(_ => status with { Waiting = waiting ?? status.Waiting });
    }

    private void ChangeStatus(Func<SyncStatus, SyncStatus> change)
    {
        SyncStatus status;

        lock (_statusLock)
        {
            status = change(_status);

            if (status == _status)
            {
                return;
            }

            _status = status;
        }

        try
        {
            StatusChanged?.Invoke(status);
        }
        catch (Exception exception)
        {
            Log.StatusSubscriberFailed(_logger, exception);
        }
    }

    private async Task<int?> CountWaitingEvents(CancellationToken cancellationToken)
    {
        if (!_options.Push)
        {
            return 0;
        }

        try
        {
            var afterPosition = await _store.LoadSyncPosition(_serverNode ?? AddressKey, SyncDirection.Push, cancellationToken);

            return await _store.CountForSync(new SyncQuery(afterPosition, _node(), null, [], MaxWaitingCount), cancellationToken);
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private static async Task<Exception?> CatchFailure(Func<Task> action, CancellationToken cancellationToken)
    {
        try
        {
            await action();

            return null;
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            return exception;
        }
    }

    private async Task<string> AskServerForItsNode(CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, "info");
        var info = await Send(request, SyncJson.Default.ServerInfo, cancellationToken);

        if (info.Protocol != SyncProtocol.Version)
        {
            throw new InvalidOperationException(
                $"The server speaks sync protocol {info.Protocol} and this app speaks {SyncProtocol.Version}. Use the same PulseSharp version on both."
            );
        }

        if (string.Equals(info.Node, _node(), StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"The server and this app are both called '{info.Node}'. Give each one its own name with pulse.Node."
            );
        }

        return info.Node;
    }

    private async Task PushAllEvents(string serverNode, CancellationToken cancellationToken)
    {
        var node = _node();

        while (true)
        {
            var afterPosition = await _store.LoadSyncPosition(serverNode, SyncDirection.Push, cancellationToken);

            var page = await _store
                .ReadForSync(new SyncQuery(afterPosition, node, null, [], _options.BatchSize), cancellationToken);

            if (page.Events.Count > 0)
            {
                await PushEvents(page.Events, cancellationToken);
            }

            if (page.ReadTo > afterPosition)
            {
                await _store.SaveSyncPosition(serverNode, SyncDirection.Push, page.ReadTo, cancellationToken);
                await _store.SaveSyncPosition(AddressKey, SyncDirection.Push, page.ReadTo, cancellationToken);
            }

            if (!page.HasMore)
            {
                return;
            }
        }
    }

    private async Task PushEvents(IReadOnlyList<StoredEvent> events, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "push");
        request.Content = JsonContent.Create(new PushRequest(events.Select(SyncEvent.From).ToList()), SyncJson.Default.PushRequest);

        var response = await Send(request, SyncJson.Default.PushResponse, cancellationToken);

        if (response.Refused > 0)
        {
            Log.SyncRefused(_logger, _options.Server!, response.Refused);
        }
    }

    private async Task PullAllEvents(string serverNode, CancellationToken cancellationToken)
    {
        while (true)
        {
            var afterPosition = await _store.LoadSyncPosition(serverNode, SyncDirection.Pull, cancellationToken);
            using var request = new HttpRequestMessage(HttpMethod.Get, PullAddress(afterPosition));
            var page = await Send(request, SyncJson.Default.PullResponse, cancellationToken);

            if (page.Events.Count > 0)
            {
                var events = page.Events.Select(syncEvent => syncEvent.ToNewEvent()).ToList();

                await _store.AppendReplicated(events, cancellationToken);

                _signal.Notify();
            }

            if (page.Next <= afterPosition)
            {
                return;
            }

            await _store.SaveSyncPosition(serverNode, SyncDirection.Pull, page.Next, cancellationToken);

            if (!page.HasMore)
            {
                return;
            }
        }
    }

    private string PullAddress(long afterPosition)
    {
        var address = new StringBuilder("pull?after=")
            .Append(afterPosition.ToString(CultureInfo.InvariantCulture))
            .Append("&max=")
            .Append(_options.BatchSize.ToString(CultureInfo.InvariantCulture));

        foreach (var prefix in _options.PullStreams)
        {
            address.Append("&stream=").Append(Uri.EscapeDataString(prefix));
        }

        return address.ToString();
    }

    private async Task<T> Send<T>(HttpRequestMessage request, JsonTypeInfo<T> type, CancellationToken cancellationToken)
    {
        request.Headers.Add(SyncProtocol.ProtocolHeader, SyncProtocol.Version.ToString(CultureInfo.InvariantCulture));
        request.Headers.Add(SyncProtocol.NodeHeader, _node());

        if (!string.IsNullOrEmpty(_options.ApiKey))
        {
            request.Headers.Add(SyncProtocol.KeyHeader, _options.ApiKey);
        }

        if (_options.Authorize is not null)
        {
            await _options.Authorize(request, cancellationToken);
        }

        using var response = await _http.SendAsync(request, cancellationToken);

        if (!response.IsSuccessStatusCode)
        {
            var reason = await response.Content.ReadAsStringAsync(cancellationToken);

            throw new HttpRequestException(
                $"The server refused the request ({(int)response.StatusCode} {response.ReasonPhrase}). {reason}".TrimEnd(),
                null,
                response.StatusCode
            );
        }

        return await response.Content.ReadFromJsonAsync(type, cancellationToken)
            ?? throw new InvalidOperationException("The server sent an empty answer.");
    }

    private TimeSpan TimeUntilNextSync()
    {
        if (_failuresInARow == 0)
        {
            return _options.Interval;
        }

        var longestWait = _options.Interval > MaxWaitAfterFailure ? _options.Interval : MaxWaitAfterFailure;
        var wait = _options.Interval * Math.Pow(2, Math.Min(_failuresInARow, 10));

        return wait < longestWait ? wait : longestWait;
    }

    private static Uri WithTrailingSlash(Uri server)
    {
        var text = server.ToString();

        return text.EndsWith('/') ? server : new Uri(text + "/");
    }
}
