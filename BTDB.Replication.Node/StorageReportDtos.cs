using System.Text.Json;
using System.Text.Json.Serialization;
using BTDB.BackendActions;

namespace BTDB.Replication.Node;

/// <summary>
/// What the replicated state holds in its storage, as one node read it, for admins: the database's canonical files,
/// the EventLog's objects, content-addressed blob totals and the non-credential leader document summary.
/// <c>Kind</c> is "Azure Blob Storage" or "Local directory"; <c>Location</c> is the container's address (without any
/// credential) or the shared directory, under which the prefixes of all parts lie.
/// </summary>
public sealed record StorageReportDto(string Kind, string Location, string Node, DateTime ReadAt, StorageDatabaseDto Database,
    StorageEventLogDto EventLog)
{
    /// <summary>Summary of content-addressed binary blobs under <c>blobs/</c>.</summary>
    public StorageBlobsDto? Blobs { get; init; }

    /// <summary>Non-credential summary of the cluster leader document (term, revision, generation and leader node ID).</summary>
    public StorageLeaderDto? Leader { get; init; }
}

/// <summary>Summary of content-addressed binary blobs stored through <see cref="INodeBlobStore"/>.</summary>
public sealed record StorageBlobsDto(string Prefix, long Count, long TotalLength, string? Error);

/// <summary>Non-credential fields of the cluster's leader document.</summary>
public sealed record StorageLeaderDto(ulong Term, ulong Revision, ulong ApplicationGeneration, string? NodeId, string? Error);

/// <summary>
/// The canonical files of one database under <c>Prefix</c>: TRLs (transaction logs; all but the newest are sealed),
/// KVIs (the key index of a checkpoint) and PVLs (values the key indexes refer to). <c>Error</c> says why they could not
/// be read; the files are then empty.
/// </summary>
public sealed record StorageDatabaseDto(string Name, string Prefix, StorageDatabaseFileDto[] Files, string? Error);

/// <summary>One canonical file. <c>Type</c> is "trl", "kvi" or "pvl". <c>Sha256</c> is the checksum of a sealed file when
/// storage keeps one; <c>DeleteAfter</c> is set once maintenance scheduled the file's deletion.</summary>
public sealed record StorageDatabaseFileDto(string Key, string Type, uint FileId, long Length, bool Sealed, string? Sha256,
    DateTime? DeleteAfter);

/// <summary>
/// The EventLog under <c>Prefix</c>, every object of every topic, and the event metadata blob (the Layer2 types of the
/// "data" topic's events) at <c>MetadataKey</c>; <c>MetadataLength</c> is null when it does not exist yet.
/// </summary>
public sealed record StorageEventLogDto(string Prefix, StorageEventLogObjectDto[] Objects, string MetadataKey, long? MetadataLength,
    string? Error);

/// <summary>One EventLog object. <c>Level</c> 0 is a split, whose <c>Number</c> is its ID; a higher level is a merged object,
/// whose <c>Number</c> is its first offset; -1 is an object of another name.</summary>
public sealed record StorageEventLogObjectDto(string Key, string Topic, int Level, ulong Number, long Length, DateTime? LastModified,
    DateTime? DeleteAfter);

/// <summary>
/// What Azure keeps beside the current blobs, counted on request: earlier versions (blob versioning keeps one for every
/// write, so for every append of a TRL or EventLog split) and soft-deleted blobs. Lengths are summed per version; storage
/// bills the blocks versions share only once. <c>Supported</c> is false for a local directory, which keeps neither.
/// </summary>
public sealed record StorageVersionsDto(bool Supported, StorageVersionGroupDto[] Groups, string? Error);

/// <summary>One prefix (<c>db/main/*.trl</c> groups a database's files by type), its current blobs, the earlier versions
/// of its blobs and its soft-deleted blobs, each as a count and a summed length.</summary>
public sealed record StorageVersionGroupDto(string Prefix, long Current, long CurrentLength, long Versions, long VersionsLength,
    long Deleted, long DeletedLength);

/// <summary>Snapshot of this node's replication role, readiness, applied event cursor and cluster membership, safe to
/// read even while the node is not ready (no storage or peer I/O).</summary>
public sealed record NodeClusterStatusDto(string NodeId, string Role, bool Ready, string? LeaderNodeId,
    string[] LiveNodeIds, bool Settling, ulong LastAppliedEventId)
{
    /// <summary>Live cluster nodes mapped from <c>NodeId</c> to their peer URL (null in single-node mode or before startup).</summary>
    public Dictionary<string, string>? LivePeerUrls { get; init; }
}

/// <summary>Source-generated JSON metadata for the node's storage report, cluster status and backend actions overview
/// DTOs, registered automatically by <see cref="BTDBNodeHosting.AddBTDBNode"/>.</summary>
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(StorageReportDto))]
[JsonSerializable(typeof(StorageBlobsDto))]
[JsonSerializable(typeof(StorageLeaderDto))]
[JsonSerializable(typeof(StorageVersionsDto))]
[JsonSerializable(typeof(NodeClusterStatusDto))]
[JsonSerializable(typeof(ActionsOverview))]
public sealed partial class BTDBNodeJsonContext : JsonSerializerContext;
