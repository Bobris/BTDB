using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.DependencyInjection;

namespace BTDB.Replication.Node.Test;

public class BlobStoreTest
{
    [Theory]
    [InlineData("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", true)]
    [InlineData("0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef", false)]
    [InlineData("0123456789abcdef", false)]
    [InlineData("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdeg", false)]
    [InlineData("../../etc/passwd", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void BlobHashValidatesLowercaseSha256Hex(string? candidate, bool expected) =>
        Assert.Equal(expected, BlobHash.IsValid(candidate));

    [Fact]
    public async Task SpoolAsyncComputesSha256AndEnforcesMaxBytes()
    {
        var payload = Encoding.UTF8.GetBytes("hello content-addressed world");
        var expectedHash = Convert.ToHexStringLower(SHA256.HashData(payload));

        var (file, sha256, size) = await BlobHash.SpoolAsync(new MemoryStream(payload), payload.Length);
        try
        {
            Assert.Equal(expectedHash, sha256);
            Assert.Equal(payload.Length, size);
            Assert.Equal(payload, await File.ReadAllBytesAsync(file));
        }
        finally
        {
            if (File.Exists(file)) File.Delete(file);
        }

        await Assert.ThrowsAsync<InvalidDataException>(() =>
            BlobHash.SpoolAsync(new MemoryStream(payload), payload.Length - 1));
    }

    [Fact]
    public async Task LocalBlobStoreStoresReadsAndDeduplicatesBlobsBesideSharedState()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var blobs = node.Services.GetRequiredService<INodeBlobStore>();

        var payload = Encoding.UTF8.GetBytes("immutable binary blob");
        var expectedHash = Convert.ToHexStringLower(SHA256.HashData(payload));

        Assert.False(await blobs.ExistsAsync(expectedHash));
        Assert.Null(await blobs.OpenReadAsync(expectedHash));

        // Invalid hashes never access the filesystem.
        Assert.False(await blobs.ExistsAsync("../escape"));
        Assert.Null(await blobs.OpenReadAsync("../escape"));
        await Assert.ThrowsAsync<ArgumentException>(() => blobs.PutVerifiedFileAsync("not-a-hash", "any"));

        // PutAsync streams, hashes and stores under <shared>/blobs/{sha256[..2]}/{sha256}.
        var (sha256, size) = await blobs.PutAsync(new MemoryStream(payload), 1024);
        Assert.Equal(expectedHash, sha256);
        Assert.Equal(payload.Length, size);
        Assert.True(await blobs.ExistsAsync(sha256));
        Assert.True(File.Exists(Path.Combine(root.Path, "data", "shared", "blobs", sha256[..2], sha256)));

        await using (var stream = await blobs.OpenReadAsync(sha256))
        {
            Assert.NotNull(stream);
            using var copy = new MemoryStream();
            await stream.CopyToAsync(copy);
            Assert.Equal(payload, copy.ToArray());
        }

        // PutVerifiedFileAsync moves the file and handles idempotent re-uploads cleanly.
        var (spooled, spooledHash, _) = await BlobHash.SpoolAsync(new MemoryStream(payload), 1024);
        Assert.Equal(expectedHash, spooledHash);
        await blobs.PutVerifiedFileAsync(spooledHash, spooled);
        Assert.False(File.Exists(spooled));

        // Enforcing maxBytes in PutAsync leaves no blob behind.
        var big = new byte[32];
        await Assert.ThrowsAsync<InvalidDataException>(() => blobs.PutAsync(new MemoryStream(big), 16));
    }
}
