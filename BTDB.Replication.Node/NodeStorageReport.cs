using System.Globalization;
using System.Text.Json;
using Azure.Storage.Blobs.Models;
using BTDB.KVDBLayer;
using BTDB.Replication.EventLog;

namespace BTDB.Replication.Node;

/// <summary>
/// The admins' view of the replicated state's storage: every canonical file of the database, every object of the
/// EventLog with its size, content-addressed blob totals and the non-credential leader document summary, read from
/// storage at each call. The application maps it to its own routes and decides who may read it.
/// </summary>
public sealed class NodeStorageReport(BTDBNode node, NodeStorage storage, IEventLogStorage eventLog, IVersionedBlob eventMetadata,
    TimeProvider time, IReplicationLeaderStorage? leaderStorage = null)
{
    public async Task<StorageReportDto> ReadAsync(CancellationToken cancellation)
    {
        var readAt = time.GetUtcNow().UtcDateTime;
        var database = ReadDatabaseAsync(node.Canonical, cancellation);
        var log = ReadEventLogAsync(eventLog, eventMetadata, cancellation);
        var blobs = ReadBlobsAsync(storage, cancellation);
        var leader = leaderStorage != null ? ReadLeaderAsync(leaderStorage, cancellation) : Task.FromResult<StorageLeaderDto?>(null);
        await Task.WhenAll(database, log, blobs, leader).ConfigureAwait(false);
        return new(storage.Kind, storage.Location, node.NodeId, readAt, database.Result, log.Result)
        {
            Blobs = blobs.Result,
            Leader = leader.Result
        };
    }

    /// <summary>Lists the whole container with versions, so it takes a while on a busy one: asked for separately.</summary>
    public async Task<StorageVersionsDto> ReadVersionsAsync(CancellationToken cancellation) =>
        storage.ListVersions is { } list ? await CountVersionsAsync(list(cancellation)) : new(false, [], null);

    /// <summary>Counts current blobs, earlier versions and soft-deleted blobs per prefix (<see cref="GroupOf"/>).</summary>
    public static async Task<StorageVersionsDto> CountVersionsAsync(IAsyncEnumerable<StoredBlobVersion> blobs)
    {
        var groups = new SortedDictionary<string, long[]>(StringComparer.Ordinal);
        try
        {
            await foreach (var blob in blobs)
            {
                var prefix = GroupOf(blob.Name);
                if (!groups.TryGetValue(prefix, out var counts)) groups[prefix] = counts = new long[6];
                var slot = blob.Deleted ? 4 : blob.Current ? 0 : 2;
                counts[slot]++;
                counts[slot + 1] += blob.Length;
            }
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new(true, [], error.Message);
        }
        return new(true, groups.Select(group => new StorageVersionGroupDto(group.Key, group.Value[0], group.Value[1], group.Value[2],
            group.Value[3], group.Value[4], group.Value[5])).ToArray(), null);
    }

    /// <summary>"db/main/*.trl" for a database's files by type, "eventlog/data/" for a topic, the first segment otherwise.</summary>
    internal static string GroupOf(string name)
    {
        var parts = name.Split('/');
        if (parts.Length >= 3 && parts[0] == "db")
        {
            var dot = parts[^1].LastIndexOf('.');
            return $"db/{parts[1]}/*{(dot >= 0 ? parts[^1][dot..] : "")}";
        }
        if (parts.Length >= 3 && parts[0] == "eventlog") return $"eventlog/{parts[1]}/";
        return parts.Length > 1 ? parts[0] + "/" : name;
    }

    /// <summary>Lists the canonical files as a restore would see them (a canonical inventory bound without authority, so
    /// nothing is written), with the deletion deadlines maintenance keeps on them.</summary>
    internal static async Task<StorageDatabaseDto> ReadDatabaseAsync(IBindableReplicationStorage canonical, CancellationToken cancellation)
    {
        try
        {
            var deadlines = new Dictionary<string, DateTimeOffset?>(StringComparer.Ordinal);
            await foreach (var file in canonical.EnumerateMaintenanceAsync(cancellation)) deadlines[file.Key] = file.DeleteAfter;
            if (deadlines.Count == 0) return new(BTDBNode.Database, NodeStorage.DatabasePrefix, [], null);
            var bound = canonical.Bind(await CanonicalTrlInventory.DiscoverAsync(canonical, BTDBNode.Genesis, cancellation));
            var files = new List<StorageDatabaseFileDto>();
            try
            {
                await foreach (var file in bound.EnumerateAsync(cancellation))
                {
                    var type = TypeOf(file.FileType);
                    var key = file.FileId.ToString(CultureInfo.InvariantCulture) + "." + type;
                    files.Add(new(key, type, file.FileId, checked((long)file.Length), file.IsSealed, file.Sha256,
                        deadlines.Remove(key, out var deadline) ? deadline?.UtcDateTime : null));
                }
            }
            finally
            {
                (bound as IDisposable)?.Dispose(); // a binding shares its root's directory and never releases it
            }
            // Listed for maintenance but outside the inventory (left by an interrupted publication): shown without a size.
            foreach (var (key, deadline) in deadlines)
            {
                var dot = key.LastIndexOf('.');
                if (dot > 0 && uint.TryParse(key.AsSpan(0, dot), NumberStyles.None, CultureInfo.InvariantCulture, out var id))
                    files.Add(new(key, key[(dot + 1)..], id, -1, false, null, deadline?.UtcDateTime));
            }
            files.Sort((a, b) => a.FileId != b.FileId ? a.FileId.CompareTo(b.FileId) : string.CompareOrdinal(a.Type, b.Type));
            return new(BTDBNode.Database, NodeStorage.DatabasePrefix, files.ToArray(), null);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new(BTDBNode.Database, NodeStorage.DatabasePrefix, [], error.Message);
        }
    }

    static string TypeOf(KVFileType type) => type switch
    {
        KVFileType.TransactionLog => "trl",
        KVFileType.KeyIndex => "kvi",
        KVFileType.PureValues => "pvl",
        _ => type.ToString().ToLowerInvariant()
    };

    internal static async Task<StorageEventLogDto> ReadEventLogAsync(IEventLogStorage eventLog, IVersionedBlob eventMetadata,
        CancellationToken cancellation)
    {
        try
        {
            var objects = new List<StorageEventLogObjectDto>();
            await foreach (var info in eventLog.ListAsync("", cancellation))
            {
                var (topic, level, number) = ParseKey(info.Key);
                objects.Add(new(info.Key, topic, level, number, info.Length, info.LastModified?.UtcDateTime, info.DeleteAfter?.UtcDateTime));
            }
            objects.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
            long? metadataLength = (await eventMetadata.ReadAsync(cancellation))?.Content.Length;
            return new(NodeStorage.EventLogPrefix, objects.ToArray(), NodeStorage.EventMetadataKey, metadataLength, null);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new(NodeStorage.EventLogPrefix, [], NodeStorage.EventMetadataKey, null, error.Message);
        }
    }

    internal static async Task<StorageBlobsDto> ReadBlobsAsync(NodeStorage storage, CancellationToken cancellation)
    {
        try
        {
            long count = 0;
            long totalLength = 0;
            if (storage.Container is { } container)
            {
                await foreach (var blob in container.GetBlobsAsync(BlobTraits.None, BlobStates.None, NodeStorage.BlobsPrefix,
                                   cancellation).ConfigureAwait(false))
                {
                    count++;
                    totalLength += blob.Properties.ContentLength ?? 0;
                }
            }
            else if (storage.Directory is { } directory)
            {
                var blobsDir = Path.Combine(directory, NodeStorage.BlobsPrefix.TrimEnd('/'));
                if (Directory.Exists(blobsDir))
                {
                    foreach (var file in Directory.EnumerateFiles(blobsDir, "*", SearchOption.AllDirectories))
                    {
                        cancellation.ThrowIfCancellationRequested();
                        if (!BlobHash.IsValid(Path.GetFileName(file))) continue;
                        count++;
                        totalLength += new FileInfo(file).Length;
                    }
                }
            }
            return new(NodeStorage.BlobsPrefix, count, totalLength, null);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new(NodeStorage.BlobsPrefix, 0, 0, error.Message);
        }
    }

    internal static async Task<StorageLeaderDto?> ReadLeaderAsync(IReplicationLeaderStorage leaderStorage,
        CancellationToken cancellation)
    {
        try
        {
            var record = await leaderStorage.ReadAsync(cancellation).ConfigureAwait(false);
            using var doc = JsonDocument.Parse(record.Json);
            var root = doc.RootElement;
            var term = root.TryGetProperty("term", out var termProp) && termProp.TryGetUInt64(out var t) ? t : 0;
            var revision = root.TryGetProperty("revision", out var revProp) && revProp.TryGetUInt64(out var r) ? r : 0;
            var generation = root.TryGetProperty("applicationGeneration", out var genProp) && genProp.TryGetUInt64(out var g) ? g : 0;
            var nodeId = root.TryGetProperty("nodeId", out var nodeProp) && nodeProp.ValueKind == JsonValueKind.String
                ? nodeProp.GetString()
                : null;
            return new(term, revision, generation, nodeId, null);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new(0, 0, 0, null, error.Message);
        }
    }

    /// <summary>"{topic}/{split ID:D20}.elog" is a split (level 0), "{topic}/l{level}/{first offset:D20}.elog" a merged
    /// object; anything else is level -1.</summary>
    internal static (string Topic, int Level, ulong Number) ParseKey(string key)
    {
        var slash = key.IndexOf('/');
        if (slash <= 0) return ("", -1, 0);
        var topic = key[..slash];
        var rest = key.AsSpan(slash + 1);
        var level = 0;
        if (rest.Length == 3 + 20 + 5 && rest[0] == 'l' && rest[1] is >= '1' and <= '9' && rest[2] == '/')
        {
            level = rest[1] - '0';
            rest = rest[3..];
        }
        return rest.Length == 20 + 5 && rest.EndsWith(".elog", StringComparison.Ordinal) &&
               ulong.TryParse(rest[..20], NumberStyles.None, CultureInfo.InvariantCulture, out var number)
            ? (topic, level, number)
            : (topic, -1, 0);
    }
}
