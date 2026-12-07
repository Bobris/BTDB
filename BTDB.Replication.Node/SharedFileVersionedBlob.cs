namespace BTDB.Replication.Node;

/// <summary>
/// A <see cref="FileSystemVersionedBlob"/> that the nodes of one process share when they use the same file (a test
/// cluster in one directory). Such a file has a single owner, so the first node opens it and the last one to dispose
/// its handle closes it.
/// </summary>
sealed class SharedFileVersionedBlob : IVersionedBlob, IDisposable
{
    static readonly Lock OpenLock = new();
    static readonly Dictionary<string, (FileSystemVersionedBlob Blob, int Users)> Opened = [];

    readonly string _path;
    readonly FileSystemVersionedBlob _blob;
    int _disposed;

    public SharedFileVersionedBlob(string path, bool flushToDisk)
    {
        _path = Path.GetFullPath(path);
        lock (OpenLock)
        {
            var (blob, users) = Opened.TryGetValue(_path, out var opened)
                ? opened
                : (new FileSystemVersionedBlob(_path, flushToDisk), 0);
            Opened[_path] = (blob, users + 1);
            _blob = blob;
        }
    }

    public ValueTask<VersionedBlobContent?> ReadAsync(CancellationToken cancellation) => _blob.ReadAsync(cancellation);

    public ValueTask<VersionedBlobWriteResult> WriteAsync(string? expectedVersion, ReadOnlyMemory<byte> content,
        CancellationToken cancellation) => _blob.WriteAsync(expectedVersion, content, cancellation);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        lock (OpenLock)
        {
            var (blob, users) = Opened[_path];
            if (users > 1)
            {
                Opened[_path] = (blob, users - 1);
                return;
            }
            Opened.Remove(_path);
            blob.Dispose();
        }
    }
}
