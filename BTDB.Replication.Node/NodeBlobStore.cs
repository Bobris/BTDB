using System.Buffers;
using System.Security.Cryptography;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;

namespace BTDB.Replication.Node;

/// <summary>
/// Content-addressed immutable binary blobs keyed by lowercase hex SHA-256, stored beside the replicated state under
/// <c>blobs/{sha256[..2]}/{sha256}</c> in the node's backing storage (local directory or Azure Blob container).
/// </summary>
public interface INodeBlobStore
{
    Task<bool> ExistsAsync(string sha256, CancellationToken cancellation = default);

    /// <summary>Returns the stored blob's byte length, or null when it does not exist.</summary>
    Task<long?> GetLengthAsync(string sha256, CancellationToken cancellation = default);

    /// <summary>Opens the blob for reading, or null when it does not exist.</summary>
    Task<Stream?> OpenReadAsync(string sha256, CancellationToken cancellation = default);

    /// <summary>
    /// Stores a local file whose SHA-256 was already verified to be <paramref name="sha256"/>.
    /// The store takes ownership of <paramref name="verifiedFile"/> (moves it on local storage, deletes it after upload
    /// on Azure).
    /// </summary>
    Task PutVerifiedFileAsync(string sha256, string verifiedFile, CancellationToken cancellation = default);

    /// <summary>Spools <paramref name="content"/> up to <paramref name="maxBytes"/>, hashes it with SHA-256 and stores
    /// it.</summary>
    /// <exception cref="InvalidDataException">Content exceeded <paramref name="maxBytes"/>.</exception>
    Task<(string Sha256, long Size)> PutAsync(Stream content, long maxBytes, CancellationToken cancellation = default);

    /// <summary>Hashes <paramref name="content"/> in memory with SHA-256 and stores it without creating a spool file.</summary>
    Task<(string Sha256, long Size)> PutAsync(ReadOnlyMemory<byte> content, CancellationToken cancellation = default);

    /// <summary>Deletes the blob if it exists (for example for data erasure or garbage collection). Returns true when a
    /// blob was deleted.</summary>
    Task<bool> DeleteAsync(string sha256, CancellationToken cancellation = default);
}

/// <summary>Validation and streaming SHA-256 spooling helpers for <see cref="INodeBlobStore"/>.</summary>
public static class BlobHash
{
    public static bool IsValid(string? sha256)
    {
        if (sha256 is not { Length: 64 }) return false;
        foreach (var c in sha256)
            if (!char.IsAsciiDigit(c) && c is not (>= 'a' and <= 'f'))
                return false;
        return true;
    }

    /// <summary>Copies a stream to a temporary file while computing lowercase hex SHA-256, at most
    /// <paramref name="maxBytes"/> bytes.</summary>
    /// <exception cref="InvalidDataException">Content exceeded <paramref name="maxBytes"/>.</exception>
    public static Task<(string File, string Sha256, long Size)> SpoolAsync(Stream content, long maxBytes,
        CancellationToken cancellation = default) =>
        SpoolAsync(content, maxBytes, null, cancellation);

    /// <summary>Copies a stream to a temporary file in <paramref name="spoolDirectory"/> (or the system temp directory
    /// when null) while computing lowercase hex SHA-256, at most <paramref name="maxBytes"/> bytes.</summary>
    /// <exception cref="InvalidDataException">Content exceeded <paramref name="maxBytes"/>.</exception>
    public static async Task<(string File, string Sha256, long Size)> SpoolAsync(Stream content, long maxBytes,
        string? spoolDirectory, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(content);
        ArgumentOutOfRangeException.ThrowIfNegative(maxBytes);
        var dir = string.IsNullOrWhiteSpace(spoolDirectory) ? Path.GetTempPath() : spoolDirectory;
        Directory.CreateDirectory(dir);
        var file = Path.Combine(dir, "btdb-blob-" + Guid.NewGuid().ToString("N"));
        var buffer = ArrayPool<byte>.Shared.Rent(81920);
        try
        {
            using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            long size = 0;
            await using (var output = File.Create(file))
            {
                while (await content.ReadAsync(buffer, cancellation).ConfigureAwait(false) is var read and > 0)
                {
                    size += read;
                    if (size > maxBytes)
                        throw new InvalidDataException($"The content is larger than {maxBytes} bytes.");
                    hash.AppendData(buffer, 0, read);
                    await output.WriteAsync(buffer.AsMemory(0, read), cancellation).ConfigureAwait(false);
                }
            }
            return (file, Convert.ToHexStringLower(hash.GetHashAndReset()), size);
        }
        catch
        {
            if (File.Exists(file)) File.Delete(file);
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}

internal static class NodeBlobStore
{
    internal static INodeBlobStore Create(NodeStorage storage, string? spoolDirectory = null, bool flushToDisk = true) =>
        storage.Container is { } container
            ? new AzureNodeBlobStore(container, spoolDirectory)
            : storage.Directory is { } directory
                ? new FileNodeBlobStore(Path.Combine(directory, NodeStorage.BlobsPrefix.TrimEnd('/')), spoolDirectory, flushToDisk)
                : throw new InvalidOperationException("NodeStorage has neither a Container nor a Directory.");

    internal static async Task<(string Sha256, long Size)> PutFromStreamAsync(INodeBlobStore store, Stream content,
        long maxBytes, string? spoolDirectory, CancellationToken cancellation)
    {
        var (file, sha256, size) = await BlobHash.SpoolAsync(content, maxBytes, spoolDirectory, cancellation).ConfigureAwait(false);
        try
        {
            await store.PutVerifiedFileAsync(sha256, file, cancellation).ConfigureAwait(false);
        }
        catch
        {
            if (File.Exists(file)) File.Delete(file);
            throw;
        }
        return (sha256, size);
    }

    internal static void ValidatePutArgs(string sha256, string verifiedFile)
    {
        if (!BlobHash.IsValid(sha256)) throw new ArgumentException("Invalid SHA-256 hash.", nameof(sha256));
        ArgumentException.ThrowIfNullOrWhiteSpace(verifiedFile);
    }
}

sealed class FileNodeBlobStore(string directory, string? spoolDirectory, bool flushToDisk) : INodeBlobStore
{
    string PathOf(string sha256) => Path.Combine(directory, sha256[..2], sha256);

    public Task<bool> ExistsAsync(string sha256, CancellationToken cancellation = default) =>
        Task.FromResult(BlobHash.IsValid(sha256) && File.Exists(PathOf(sha256)));

    public Task<long?> GetLengthAsync(string sha256, CancellationToken cancellation = default)
    {
        if (!BlobHash.IsValid(sha256)) return Task.FromResult<long?>(null);
        try
        {
            var info = new FileInfo(PathOf(sha256));
            return Task.FromResult<long?>(info.Exists ? info.Length : null);
        }
        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException)
        {
            return Task.FromResult<long?>(null);
        }
    }

    public Task<Stream?> OpenReadAsync(string sha256, CancellationToken cancellation = default)
    {
        if (!BlobHash.IsValid(sha256)) return Task.FromResult<Stream?>(null);
        try { return Task.FromResult<Stream?>(File.OpenRead(PathOf(sha256))); }
        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException)
        {
            return Task.FromResult<Stream?>(null);
        }
    }

    public Task PutVerifiedFileAsync(string sha256, string verifiedFile, CancellationToken cancellation = default)
    {
        NodeBlobStore.ValidatePutArgs(sha256, verifiedFile);
        cancellation.ThrowIfCancellationRequested();
        var target = PathOf(sha256);
        if (string.Equals(Path.GetFullPath(verifiedFile), Path.GetFullPath(target), StringComparison.Ordinal))
            return Task.CompletedTask;
        if (File.Exists(target))
        {
            File.Delete(verifiedFile);
            return Task.CompletedTask;
        }
        var staged = CreateStagedPath(target, sha256);
        try
        {
            File.Move(verifiedFile, staged);
            if (flushToDisk)
                using (var fs = new FileStream(staged, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
                    fs.Flush(flushToDisk: true);
            CommitStaged(staged, target);
        }
        catch
        {
            if (File.Exists(staged)) File.Delete(staged);
            throw;
        }
        return Task.CompletedTask;
    }

    public Task<(string Sha256, long Size)> PutAsync(Stream content, long maxBytes,
        CancellationToken cancellation = default) =>
        NodeBlobStore.PutFromStreamAsync(this, content, maxBytes, spoolDirectory, cancellation);

    public async Task<(string Sha256, long Size)> PutAsync(ReadOnlyMemory<byte> content,
        CancellationToken cancellation = default)
    {
        cancellation.ThrowIfCancellationRequested();
        var sha256 = Convert.ToHexStringLower(SHA256.HashData(content.Span));
        var target = PathOf(sha256);
        if (File.Exists(target)) return (sha256, content.Length);
        var staged = CreateStagedPath(target, sha256);
        try
        {
            await using (var output = new FileStream(staged, FileMode.CreateNew, FileAccess.Write, FileShare.None, 81920,
                             useAsync: true))
            {
                await output.WriteAsync(content, cancellation).ConfigureAwait(false);
                if (flushToDisk) output.Flush(flushToDisk: true);
            }
            CommitStaged(staged, target);
        }
        catch
        {
            if (File.Exists(staged)) File.Delete(staged);
            throw;
        }
        return (sha256, content.Length);
    }

    static string CreateStagedPath(string target, string sha256)
    {
        var parent = Path.GetDirectoryName(target)!;
        Directory.CreateDirectory(parent);
        return Path.Combine(parent, sha256 + "." + Guid.NewGuid().ToString("N") + ".tmp");
    }

    static void CommitStaged(string staged, string target)
    {
        try { File.Move(staged, target, overwrite: false); }
        catch (IOException) when (File.Exists(target)) { File.Delete(staged); }
    }

    public Task<bool> DeleteAsync(string sha256, CancellationToken cancellation = default)
    {
        cancellation.ThrowIfCancellationRequested();
        if (!BlobHash.IsValid(sha256)) return Task.FromResult(false);
        var target = PathOf(sha256);
        if (!File.Exists(target)) return Task.FromResult(false);
        try
        {
            File.Delete(target);
            return Task.FromResult(true);
        }
        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException)
        {
            return Task.FromResult(false);
        }
    }
}

sealed class AzureNodeBlobStore(BlobContainerClient container, string? spoolDirectory) : INodeBlobStore
{
    static readonly BlobUploadOptions IfNoneMatchOptions = new()
    {
        Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All }
    };

    BlobClient Blob(string sha256) => container.GetBlobClient($"{NodeStorage.BlobsPrefix}{sha256[..2]}/{sha256}");

    public async Task<bool> ExistsAsync(string sha256, CancellationToken cancellation = default) =>
        BlobHash.IsValid(sha256) && await Blob(sha256).ExistsAsync(cancellation).ConfigureAwait(false);

    public async Task<long?> GetLengthAsync(string sha256, CancellationToken cancellation = default)
    {
        if (!BlobHash.IsValid(sha256)) return null;
        try
        {
            var properties = await Blob(sha256).GetPropertiesAsync(cancellationToken: cancellation).ConfigureAwait(false);
            return properties.Value.ContentLength;
        }
        catch (RequestFailedException error) when (error.Status == 404) { return null; }
    }

    public async Task<Stream?> OpenReadAsync(string sha256, CancellationToken cancellation = default)
    {
        if (!BlobHash.IsValid(sha256)) return null;
        try { return await Blob(sha256).OpenReadAsync(cancellationToken: cancellation).ConfigureAwait(false); }
        catch (RequestFailedException error) when (error.Status == 404) { return null; }
    }

    public async Task PutVerifiedFileAsync(string sha256, string verifiedFile, CancellationToken cancellation = default)
    {
        NodeBlobStore.ValidatePutArgs(sha256, verifiedFile);
        await using (var stream = File.OpenRead(verifiedFile))
        {
            try
            {
                await Blob(sha256).UploadAsync(stream, IfNoneMatchOptions, cancellation).ConfigureAwait(false);
            }
            catch (RequestFailedException error) when (error.Status is 409 or 412) { }
        }
        File.Delete(verifiedFile);
    }

    public Task<(string Sha256, long Size)> PutAsync(Stream content, long maxBytes,
        CancellationToken cancellation = default) =>
        NodeBlobStore.PutFromStreamAsync(this, content, maxBytes, spoolDirectory, cancellation);

    public async Task<(string Sha256, long Size)> PutAsync(ReadOnlyMemory<byte> content,
        CancellationToken cancellation = default)
    {
        var sha256 = Convert.ToHexStringLower(SHA256.HashData(content.Span));
        try
        {
            await Blob(sha256).UploadAsync(BinaryData.FromBytes(content), IfNoneMatchOptions, cancellation)
                .ConfigureAwait(false);
        }
        catch (RequestFailedException error) when (error.Status is 409 or 412) { }
        return (sha256, content.Length);
    }

    public async Task<bool> DeleteAsync(string sha256, CancellationToken cancellation = default)
    {
        if (!BlobHash.IsValid(sha256)) return false;
        return (await Blob(sha256).DeleteIfExistsAsync(cancellationToken: cancellation).ConfigureAwait(false)).Value;
    }
}
