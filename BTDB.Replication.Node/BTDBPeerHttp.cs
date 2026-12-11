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

    internal BTDBPeerHttp(string? peerKey)
    {
        var handler = new SocketsHttpHandler
        {
            ConnectTimeout = TimeSpan.FromSeconds(3),
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(1),
            AllowAutoRedirect = false,
            UseCookies = false
        };
        Client = new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
        if (!string.IsNullOrEmpty(peerKey))
        {
            _peerKeyBytes = Encoding.UTF8.GetBytes(peerKey);
            Client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", peerKey);
        }
    }

    /// <summary>
    /// Shared peer <see cref="HttpClient"/> configured with a 3 s connect timeout, 1 min idle pooling, no redirects,
    /// no cookies, infinite request timeout (callers pass their own <see cref="CancellationToken"/>) and
    /// <c>Authorization: Bearer &lt;PeerKey&gt;</c> in cluster mode.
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

    /// <summary>Combines a peer origin (e.g. from presence) with an internal path and optional query string.</summary>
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
