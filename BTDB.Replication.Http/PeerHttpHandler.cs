using System;
using System.Buffers;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;

namespace BTDB.Replication.Http;

static class PeerHttpHandler
{
    /// <summary>A peer that went away can take its address with it, and connection attempts to that address are then
    /// dropped silently. Without this limit one attempt hangs for the operating system's timeout, about two minutes on
    /// Linux, and the caller's deadline does not help an event log request, which has none.</summary>
    internal static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(3);

    /// <summary>Never forwards a credential-bearing POST to a redirect target.</summary>
    internal static SocketsHttpHandler Create() => new()
    {
        AllowAutoRedirect = false, UseCookies = false, ConnectTimeout = ConnectTimeout
    };

    // A declared length is read straight into an exact array; otherwise the body is buffered up to the limit.
    internal static async Task<byte[]> ReadBoundedAsync(Stream stream, long? length, int maximum, string limitError,
        CancellationToken cancellation)
    {
        if (length is { } declared)
        {
            if (declared < 0 || declared > maximum) throw new IOException(limitError);
            var exact = new byte[declared];
            await stream.ReadExactlyAsync(exact, cancellation).ConfigureAwait(false);
            return exact;
        }
        using var result = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent((int)Math.Min(maximum + 1L, 81920L));
        try
        {
            while (true)
            {
                var remaining = maximum + 1L - result.Length;
                var toRead = (int)Math.Min(buffer.Length, remaining);
                var count = await stream.ReadAsync(buffer.AsMemory(0, toRead), cancellation).ConfigureAwait(false);
                if (count == 0) return result.ToArray();
                if (result.Length + count > maximum) throw new IOException(limitError);
                result.Write(buffer, 0, count);
            }
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); }
    }

    internal static async Task WriteOctetStreamAsync(HttpResponse response, ReadOnlyMemory<byte> bytes,
        CancellationToken cancellation)
    {
        response.ContentType = "application/octet-stream";
        response.ContentLength = bytes.Length;
        await response.Body.WriteAsync(bytes, cancellation).ConfigureAwait(false);
    }
}
