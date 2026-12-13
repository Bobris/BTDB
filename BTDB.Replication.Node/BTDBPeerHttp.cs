using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Http;

namespace BTDB.Replication.Node;

/// <summary>
/// Shared HTTP client and request verifier for application routes between cluster peers.
/// </summary>
public sealed class BTDBPeerHttp : IDisposable
{
    readonly byte[]? _peerKeyBytes;
    readonly Func<string, string?>? _resolvePeerUrl;

    internal BTDBPeerHttp(string? peerKey, Func<string, string?>? resolvePeerUrl = null,
        Action<SocketsHttpHandler>? configureHandler = null)
    {
        _resolvePeerUrl = resolvePeerUrl;
        var handler = new SocketsHttpHandler
        {
            ConnectTimeout = TimeSpan.FromSeconds(3),
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(1),
            AllowAutoRedirect = false,
            UseCookies = false
        };
        configureHandler?.Invoke(handler);
        Client = new HttpClient(handler)
        {
            Timeout = Timeout.InfiniteTimeSpan,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionOrLower
        };
        if (!string.IsNullOrEmpty(peerKey))
        {
            _peerKeyBytes = Encoding.UTF8.GetBytes(peerKey);
            Client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", peerKey);
        }
    }

    /// <summary>
    /// Shared peer <see cref="HttpClient"/> configured with a 3 s connect timeout, 1 min idle pooling, no redirects,
    /// no cookies, HTTP/2 preference with HTTP/1.1 fallback, infinite request timeout (callers pass their own
    /// <see cref="CancellationToken"/>) and <c>Authorization: Bearer &lt;PeerKey&gt;</c> in cluster mode.
    /// </summary>
    public HttpClient Client { get; }

    /// <summary>Constant-time Bearer verification against the cluster's <see cref="NodeClusterOptions.PeerKey"/>;
    /// always false outside cluster mode.</summary>
    public bool IsAuthorized(HttpContext http)
    {
        ArgumentNullException.ThrowIfNull(http);
        if (_peerKeyBytes == null) return false;
        var authorization = http.Request.Headers.Authorization;
        if (authorization.Count != 1) return false;
        var value = authorization[0];
        if (value == null || !value.StartsWith("Bearer ", StringComparison.Ordinal)) return false;
        return CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(value[7..]), _peerKeyBytes);
    }

    /// <summary>Resolves a live peer's URL by its <paramref name="nodeId"/> from cluster presence and combines it with
    /// <paramref name="pathAndQuery"/>. Returns false in single-node mode or when the peer is not currently present.</summary>
    public bool TryBuildPeerUri(string nodeId, string pathAndQuery, [NotNullWhen(true)] out Uri? uri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(pathAndQuery);
        if (_resolvePeerUrl?.Invoke(nodeId) is { Length: > 0 } peerUrl)
        {
            uri = BuildUri(peerUrl, pathAndQuery);
            return true;
        }
        uri = null;
        return false;
    }

    /// <summary>Resolves a live peer's URL by its <paramref name="nodeId"/> from cluster presence and combines it with
    /// <paramref name="pathAndQuery"/>; throws <see cref="InvalidOperationException"/> if the peer is not currently
    /// known.</summary>
    public Uri BuildPeerUri(string nodeId, string pathAndQuery) =>
        TryBuildPeerUri(nodeId, pathAndQuery, out var uri)
            ? uri
            : throw new InvalidOperationException($"Peer '{nodeId}' is not currently known in cluster presence.");

    /// <summary>Combines a peer origin (e.g. from <see cref="BTDBNode.GetLivePeers"/>) with an internal path and
    /// optional query string.</summary>
    public static Uri BuildUri(string peerUrl, string pathAndQuery)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(peerUrl);
        ArgumentException.ThrowIfNullOrWhiteSpace(pathAndQuery);
        var baseUri = peerUrl.TrimEnd('/');
        return new Uri(pathAndQuery.StartsWith('/') ? baseUri + pathAndQuery : $"{baseUri}/{pathAndQuery}",
            UriKind.Absolute);
    }

    public void Dispose() => Client.Dispose();
}
