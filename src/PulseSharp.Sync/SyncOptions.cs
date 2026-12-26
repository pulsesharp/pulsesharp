namespace PulseSharp.Sync;

/// <summary>How this app syncs with the server.</summary>
public sealed class SyncOptions
{
    /// <summary>The address of the server, for example <c>https://cloud.example.com/pulse/sync</c>. Required.</summary>
    public Uri? Server { get; set; }

    /// <summary>The key that the server gave this device.</summary>
    public string? ApiKey { get; set; }

    /// <summary>Whether to send events to the server. The default is <see langword="true"/>.</summary>
    public bool Push { get; set; } = true;

    /// <summary>Whether to receive events from the server. The default is <see langword="true"/>.</summary>
    public bool Pull { get; set; } = true;

    /// <summary>Receives only streams that start with one of these, for example <c>Product-</c>. Empty means all.</summary>
    public IList<string> PullStreams { get; } = [];

    /// <summary>How often to sync. The default is 5 seconds, and longer while the server is away.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>The most events in one request. The default is 200.</summary>
    public int BatchSize { get; set; } = 200;

    /// <summary>Changes each request before it is sent, for example to add a token.</summary>
    public Func<HttpRequestMessage, CancellationToken, Task>? Authorize { get; set; }

    /// <summary>Sends the requests, for example through a proxy.</summary>
    public HttpMessageHandler? HttpHandler { get; set; }
}
