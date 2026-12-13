using System.Runtime.CompilerServices;
using Azure;
using Azure.Core;
using Azure.Identity;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using BTDB.Replication.Azure;
using BTDB.Replication.EventLog;
using Microsoft.AspNetCore.DataProtection;

namespace BTDB.Replication.Node;

/// <summary>
/// Where the replicated state lives: the leader document, the EventLog, the event metadata (the Layer2 types of the
/// "data" topic's events), the canonical database files and the Data Protection key ring, which every node must share
/// to read a cookie another node made. Local directories for a single node or several nodes of one process; one Azure
/// Blob container for a real cluster, laid out as <c>cluster/leader.json</c>, <c>eventlog/</c>,
/// <c>events/data.layer2</c>, <c>db/main/</c>, <c>blobs/</c> and <c>dataprotection/keys.xml</c>. The application may
/// keep its own objects beside them, in <see cref="Container"/> or <see cref="Directory"/>, under another prefix.
/// </summary>
public sealed record NodeStorage(
    Func<IServiceProvider, IReplicationLeaderStorage> Leader,
    Func<IServiceProvider, IEventLogStorage> EventLog,
    Func<IServiceProvider, IVersionedBlob> EventMetadata,
    IBindableReplicationStorage Canonical,
    Action<IDataProtectionBuilder> PersistKeys)
{
    public const string LocalDirectoryKind = "Local directory";
    public const string AzureBlobStorageKind = "Azure Blob Storage";

    /// <summary><see cref="LocalDirectoryKind"/> or <see cref="AzureBlobStorageKind"/>.</summary>
    public string Kind { get; init; } = "";

    /// <summary>The container's address without any credential, or the shared directory; the parts lie under it at the
    /// same relative keys either way (<see cref="DatabasePrefix"/>, <see cref="EventLogPrefix"/>, <see cref="EventMetadataKey"/>).</summary>
    public string Location { get; init; } = "";

    /// <summary>Lists every blob of the container with its earlier versions and soft-deleted blobs; only on Azure.</summary>
    public Func<CancellationToken, IAsyncEnumerable<StoredBlobVersion>>? ListVersions { get; init; }

    /// <summary>Asynchronous one-time storage preparation executed during node startup (for example creating the Azure
    /// container with retries when missing). Null when no remote initialization is needed.</summary>
    public Func<CancellationToken, Task>? EnsureReadyAsync { get; init; }

    /// <summary>On Azure, a client of the container with the SDK's ordinary retries, for the application's own
    /// immutable objects. Null on local storage.</summary>
    public BlobContainerClient? Container { get; init; }

    /// <summary>On local storage, the shared directory, for the application's own files. Null on Azure.</summary>
    public string? Directory { get; init; }

    public const string DatabasePrefix = "db/" + BTDBNode.Database + "/";
    public const string EventLogPrefix = "eventlog/";
    public const string EventMetadataKey = "events/" + BTDBNode.DataTopic + ".layer2";
    public const string BlobsPrefix = "blobs/";

    /// <summary>The leader document of a new cluster.</summary>
    public static string InitialLeaderJson(string clusterId) =>
        $$"""{"format":1,"clusterId":"{{System.Text.Json.JsonEncodedText.Encode(clusterId)}}","term":0,"revision":0,"applicationGeneration":0,"databaseNames":[]} """;

    /// <summary>True when AKS injected a workload identity into this pod (AZURE_CLIENT_ID, AZURE_TENANT_ID and the token
    /// file named by AZURE_FEDERATED_TOKEN_FILE).</summary>
    public static bool HasWorkloadIdentity =>
        !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("AZURE_FEDERATED_TOKEN_FILE"));

    /// <summary>The storage <paramref name="options"/> describe; relative directories are resolved against
    /// <paramref name="contentRoot"/>. No blocking remote network calls are made here; on Azure, container creation
    /// happens asynchronously via <see cref="EnsureReadyAsync"/> on node startup.</summary>
    public static NodeStorage Create(BTDBNodeOptions options, string contentRoot)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ClusterId);
        if (options.LeaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "LeaseDuration must be positive.");
        var cluster = options.Cluster;
        if (cluster?.Azure is { } azure)
            return Azure(options.ClusterId, azure, options.LeaseDuration, options.AzureCredential);
        if (cluster != null && string.IsNullOrWhiteSpace(cluster.SharedDirectory))
            throw new InvalidOperationException("A cluster needs Cluster:Azure (or Cluster:SharedDirectory for nodes of one process).");
        var dataDirectory = Path.GetFullPath(options.DataDirectory, contentRoot);
        // Single node, or a test cluster whose nodes share one directory in this process.
        var shared = cluster?.SharedDirectory is { Length: > 0 } sharedDirectory
            ? Path.GetFullPath(sharedDirectory, contentRoot)
            : Path.Combine(dataDirectory, "shared");
        var flush = options.FlushToDisk;
        var initial = InitialLeaderJson(options.ClusterId);
        var keys = Path.Combine(cluster != null ? shared : dataDirectory, "keys");
        var leaseDuration = options.LeaseDuration;
        // Factories, so the container disposes the storages with the host: a file-system store keeps its directory
        // lock and the in-memory leader lease until its last instance is disposed.
        return new(
            _ => new FileSystemLeaderStorage(Path.Combine(shared, "leader"), leaseDuration, initial, flushToDisk: flush),
            _ => new FileSystemEventLogStorage(Path.Combine(shared, "eventlog"), flushToDisk: flush),
            _ => new SharedFileVersionedBlob(Path.Combine(shared, "events", BTDBNode.DataTopic + ".layer2"), flush),
            new FileSystemReplicationStorage(Path.Combine(shared, "db", BTDBNode.Database), flushToDisk: flush),
            dataProtection => dataProtection.PersistKeysToFileSystem(new DirectoryInfo(keys)))
        {
            Kind = LocalDirectoryKind, Location = shared, Directory = shared
        };
    }

    static NodeStorage Azure(string clusterId, NodeAzureOptions azure, TimeSpan leaseDuration, TokenCredential? credential)
    {
        if (leaseDuration < TimeSpan.FromSeconds(15) || leaseDuration > TimeSpan.FromSeconds(60) ||
            leaseDuration.Ticks % TimeSpan.TicksPerSecond != 0)
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "Azure finite leases require 15–60 whole seconds.");
        var hasConnectionString = !string.IsNullOrWhiteSpace(azure.ConnectionString);
        var hasServiceUri = !string.IsNullOrWhiteSpace(azure.ServiceUri);
        if (hasConnectionString == hasServiceUri)
            throw new InvalidOperationException("Set exactly one of Cluster:Azure:ConnectionString and Cluster:Azure:ServiceUri.");
        var containerName = string.IsNullOrWhiteSpace(azure.Container) ? clusterId : azure.Container;
        // Uses WorkloadIdentityCredential when AKS injects one, otherwise falls back to DefaultAzureCredential for local dev.
        var token = new Lazy<TokenCredential>(() =>
            credential ?? (HasWorkloadIdentity ? new WorkloadIdentityCredential() : new DefaultAzureCredential()));
        // BTDB reconciles ambiguous conditional writes itself, so its clients never retry; authority (the lease) and
        // data transfers use separate clients, so a slow upload cannot delay a renewal.
        BlobContainerClient Container(int retries)
        {
            var clientOptions = new BlobClientOptions();
            clientOptions.Retry.MaxRetries = retries;
            var service = hasServiceUri
                ? new BlobServiceClient(new Uri(azure.ServiceUri), token.Value, clientOptions)
                : new BlobServiceClient(azure.ConnectionString, clientOptions);
            return service.GetBlobContainerClient(containerName);
        }
        var data = Container(0);
        var authority = Container(0);
        var ordinary = Container(3); // Data Protection, container creation and immutable application objects expect retries
        var initial = InitialLeaderJson(clusterId);
        var containerReady = 0;
        Func<CancellationToken, Task>? ensureReady = azure.CreateContainerIfNotExists
            ? async cancellation =>
            {
                if (Volatile.Read(ref containerReady) != 0) return;
                try
                {
                    if (!await ordinary.ExistsAsync(cancellation).ConfigureAwait(false))
                        await ordinary.CreateIfNotExistsAsync(cancellationToken: cancellation).ConfigureAwait(false);
                }
                catch (RequestFailedException error) when (error.Status == 403)
                {
                    // Container-scoped RBAC may grant blob operations without container metadata/create permission.
                }
                Volatile.Write(ref containerReady, 1);
            }
            : null;
        return new(
            _ => new AzureLeaderStorage(authority.GetBlobClient("cluster/leader.json"), leaseDuration, initial),
            _ => new AzureEventLogStorage(data, EventLogPrefix.TrimEnd('/')),
            _ => new AzureVersionedBlob(data.GetBlobClient(EventMetadataKey)),
            new AzureReplicationStorage(data, DatabasePrefix.TrimEnd('/')),
            dataProtection =>
            {
                dataProtection.PersistKeysToAzureBlobStorage(ordinary.GetBlobClient("dataprotection/keys.xml"));
                // Whoever reads the container cannot forge a cookie without the vault too.
                if (!string.IsNullOrWhiteSpace(azure.KeyVaultKey))
                    dataProtection.ProtectKeysWithAzureKeyVault(new Uri(azure.KeyVaultKey), token.Value);
            })
        {
            Kind = AzureBlobStorageKind,
            Location = new UriBuilder(data.Uri) { Query = "" }.Uri.ToString(), // a SAS connection string puts its token in the query
            ListVersions = cancellation => ListVersionsAsync(ordinary, cancellation),
            EnsureReadyAsync = ensureReady,
            Container = ordinary
        };
    }

    static async IAsyncEnumerable<StoredBlobVersion> ListVersionsAsync(BlobContainerClient container,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        await foreach (var blob in container.GetBlobsAsync(BlobTraits.None, BlobStates.Version | BlobStates.Deleted, prefix: null,
                           cancellation))
            yield return new(blob.Name, blob.Properties.ContentLength ?? 0, blob.Deleted != true && blob.IsLatestVersion != false,
                blob.Deleted == true);
    }
}

/// <summary>One blob or one earlier version of it, as Azure lists them with versions and soft-deleted blobs.</summary>
public readonly record struct StoredBlobVersion(string Name, long Length, bool Current, bool Deleted);
