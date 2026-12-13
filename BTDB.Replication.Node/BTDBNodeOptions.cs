using System.Net.Http;
using System.Reflection;
using Azure.Core;
using BTDB.BackendActions;
using BTDB.EventStoreLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;

namespace BTDB.Replication.Node;

/// <summary>
/// What <see cref="BTDBNodeHosting.AddBTDBNode"/> needs from the application: its cluster's name and application
/// generation. Everything else has a default that suits a server; relations, event handlers and backend action handlers
/// are discovered by the source generator unless overridden.
/// </summary>
public sealed record BTDBNodeOptions
{
    /// <summary>The cluster's name: the leader document's cluster ID, the Data Protection application name and the
    /// default Azure container. Every node of one cluster uses the same.</summary>
    public required string ClusterId { get; init; }

    /// <summary>Raise this with every change to persisted relations (must be positive, starting at 1): a node of a
    /// higher generation takes over from older nodes and publishes its schema, and older builds can never lead again.</summary>
    public required ulong ApplicationGeneration { get; init; }

    /// <summary>Assemblies containing source-generated BTDB relations, event handlers or backend action handlers.
    /// Their module initializers are executed before discovery so separate domain projects work automatically.</summary>
    public IReadOnlyList<Assembly>? DomainAssemblies { get; init; }

    /// <summary>Relations of the database. <see cref="BackendActions.RelationTypes"/> are added when missing.
    /// When omitted, every source-generated relation interface is registered (filtered by
    /// <see cref="RelationNamespaces"/> when set).</summary>
    public IReadOnlyList<Type>? Relations { get; init; }

    /// <summary>Namespace prefixes (exact namespace or nested sub-namespaces) to include when discovering relations
    /// automatically. When omitted alongside <see cref="Relations"/>, every registered relation interface is included.
    /// When combined with <see cref="Relations"/>, both explicit and matching discovered relations are included.
    /// <see cref="BackendActions.RelationTypes"/> are always added.</summary>
    public IReadOnlyList<string>? RelationNamespaces { get; init; }

    /// <summary>Namespace prefixes (exact namespace or nested sub-namespaces) to include when discovering generated
    /// event handlers and backend action handlers automatically. When omitted, handlers from all namespaces are
    /// included (subject to <see cref="HandlerFilter"/>).</summary>
    public IReadOnlyList<string>? HandlerNamespaces { get; init; }

    /// <summary>Optional predicate filtering discovered generated event handlers and backend action handlers.
    /// Combined with <see cref="HandlerNamespaces"/> when both are set.</summary>
    public Func<Type, bool>? HandlerFilter { get; init; }

    /// <summary>The application's event handlers; the node adds those of <see cref="BackendActions"/> to the returned
    /// dispatcher. Called once, when the application starts. When omitted, every generated
    /// <see cref="IEventHandler{TEvent}"/> and <see cref="IEventHandler{TEvent, TResult}"/> is registered from the
    /// container.</summary>
    public Func<IServiceProvider, EventDispatcher>? Handlers { get; init; }

    /// <summary>Moves the data of a generation to the next one in the leader's schema commit
    /// (<see cref="ObjectDB.InitializeRelations(IEnumerable{Type}, ulong, Action{IObjectDBTransaction, ulong})"/>).
    /// Adding relations, fields and indexes needs none.</summary>
    public Action<IObjectDBTransaction, ulong>? Upgrade { get; init; }

    /// <summary>Optional customization of the database's <see cref="DBOptions"/> (for example a custom
    /// <see cref="IType2NameRegistry"/> or cipher) applied before opening the ObjectDB. Auto-registration of relations
    /// always stays disabled so only the leader writes schemas.</summary>
    public Action<DBOptions>? ConfigureObjectDB { get; init; }

    /// <summary>Optional <see cref="ITypeNameMapper"/> for Layer2 event serialization, supporting persisted event
    /// class and namespace renames across upgrades. Every node must use the same mapping.</summary>
    public ITypeNameMapper? TypeNameMapper { get; init; }

    /// <summary>When true, configures <see cref="EventPoisonOptions"/> on the node's <see cref="EventPublisher"/> so
    /// events whose consumption crashes or repeatedly fails fatally are skipped cluster-wide via leader.json.</summary>
    public bool EnablePoisonEventSkipping { get; init; }

    /// <summary>Optional transformation of <see cref="EventPublisherOptions"/> applied after the node's defaults
    /// (cluster, time provider, detachment, poison skipping, type-name mapper, max event size and logging).</summary>
    public Func<EventPublisherOptions, EventPublisherOptions>? ConfigureEventPublisher { get; init; }

    /// <summary>This node's own directory: the local cache of the database, blob upload spooling (<c>tmp/</c>), and
    /// for a single node also the shared state (<c>shared/</c>) and the Data Protection keys (<c>keys/</c>). Relative
    /// to the content root.</summary>
    public string DataDirectory { get; init; } = "data";

    /// <summary>Directory used by <see cref="INodeBlobStore.PutAsync(Stream, long, CancellationToken)"/> to spool
    /// uploads before hashing and storing; defaults to <c>&lt;DataDirectory&gt;/tmp</c>. Relative to the content root.</summary>
    public string? BlobSpoolDirectory { get; init; }

    /// <summary>Null for a single node, which needs no peers and keeps everything in <see cref="DataDirectory"/>.</summary>
    public NodeClusterOptions? Cluster { get; init; }

    /// <summary>False only for development and tests: local writes then survive a crash of the process, not of the machine.</summary>
    public bool FlushToDisk { get; init; } = true;

    /// <summary>How long the EventLog keeps sealed objects of the database's "data" topic; defaults to 30 days.
    /// Null keeps the whole history forever. Keep this well above the oldest database backup or offline node that may
    /// replay from it. Overridden when <see cref="EventLog"/>'s <see cref="EventLogOptions.Retention"/> returns a
    /// non-null policy for <see cref="BTDBNode.DataTopic"/>.</summary>
    public TimeSpan? DataEventLogRetention { get; init; } = TimeSpan.FromDays(30);

    /// <summary>Options of the EventLog, such as retention of additional topics. Every node must give the same
    /// answers.</summary>
    public EventLogOptions? EventLog { get; init; }

    /// <summary>Worker CPU capacity for backend actions (100 is one core); null defaults to 100 per processor
    /// (at least 1000). Applied before <see cref="ConfigureActions"/>.</summary>
    public int? ActionWorkerCpu { get; init; }

    /// <summary>Whether this node runs a backend actions worker (null defaults to true); it still coordinates while it
    /// leads. Applied before <see cref="ConfigureActions"/>.</summary>
    public bool? ActionRunWorker { get; init; }

    /// <summary>Adjusts the backend actions host after the node's defaults: a 10 s worker timeout, a 15 s lease, a 3 s poll,
    /// 100 CPU units per core (at least 1000) and the host's <see cref="TimeProvider"/>.</summary>
    public Action<BackendActionsOptions>? ConfigureActions { get; init; }

    /// <summary>When the leader publishes a checkpoint: BTDB's default waits for 64 MiB of log and the previous KVI's
    /// length, a rotated TRL or a day, at most every 5 minutes.</summary>
    public CheckpointPolicy Checkpoints { get; init; } = new();

    /// <summary>How long maintenance keeps a replaced canonical file; keep it well above the longest restore.</summary>
    public TimeSpan DeletionDelay { get; init; } = TimeSpan.FromDays(1);

    /// <summary>Duration of the cluster leader lease (15–60 whole seconds on Azure Blob Storage; defaults to 15 s).</summary>
    public TimeSpan LeaseDuration { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>Opt-in replication no-progress watchdogs; when an activation, publication or maintenance budget expires,
    /// the node fences authority and terminates with exit code 75 (<see cref="BTDBNode.RequestFatalRestart"/>).</summary>
    public ReplicationProgressTimeouts? ProgressTimeouts { get; init; }

    /// <summary>Optional local port that peer routes (<see cref="BTDBNodeHosting.PeerRoutePrefix"/> and
    /// <c>peerOnlyPrefixes</c>) are restricted to; requests on any other local port answer <c>404 Not Found</c>.</summary>
    public int? PeerPort { get; init; }

    /// <summary>Optional customization of <see cref="BTDBPeerHttp"/>'s <see cref="SocketsHttpHandler"/> (for example
    /// internal cluster CA validation or mTLS certificates).</summary>
    public Action<SocketsHttpHandler>? ConfigurePeerHttpHandler { get; init; }

    /// <summary>Configures ASP.NET Core Data Protection with <see cref="ClusterId"/> as its application name and the key
    /// ring in the node's storage, so a cookie one node made is readable on every node. False leaves it to the application.</summary>
    public bool DataProtection { get; init; } = true;

    /// <summary>How the node reaches Azure through <see cref="NodeAzureOptions.ServiceUri"/> and Key Vault; defaults to
    /// <c>WorkloadIdentityCredential</c> when <see cref="NodeStorage.HasWorkloadIdentity"/> is true, and
    /// <c>DefaultAzureCredential</c> otherwise.</summary>
    public TokenCredential? AzureCredential { get; init; }
}

/// <summary>One node of a cluster. Usually bound from configuration.</summary>
public sealed class NodeClusterOptions
{
    /// <summary>This node's identity, unique and stable across restarts (a StatefulSet pod name).</summary>
    public string NodeId { get; set; } = "";

    /// <summary>This node's origin as other nodes reach it, on the port it serves everything on. Use HTTPS between
    /// machines: every peer request carries <see cref="PeerKey"/>.</summary>
    public string PeerUrl { get; set; } = "";

    /// <summary>Bearer key shared by the nodes for their requests to each other.</summary>
    public string PeerKey { get; set; } = "";

    /// <summary>File-system storage shared by every node of a cluster that runs in one process (tests). Relative to the
    /// content root.</summary>
    public string? SharedDirectory { get; set; }

    /// <summary>Azure Blob storage shared by the nodes; required for a cluster of separate processes.</summary>
    public NodeAzureOptions? Azure { get; set; }
}

/// <summary>The Azure Blob container that holds a cluster's shared state.</summary>
public sealed class NodeAzureOptions
{
    /// <summary>A storage connection string (Azurite locally). Set this or <see cref="ServiceUri"/>.</summary>
    public string ConnectionString { get; set; } = "";

    /// <summary>The storage account's blob endpoint, reached with <see cref="BTDBNodeOptions.AzureCredential"/>.</summary>
    public string ServiceUri { get; set; } = "";

    /// <summary>The container holding the leader document, EventLog, database files and Data Protection keys; empty is
    /// <see cref="BTDBNodeOptions.ClusterId"/>.</summary>
    public string Container { get; set; } = "";

    /// <summary>A Key Vault key that wraps the Data Protection key ring at rest; empty leaves the ring unwrapped in the
    /// container.</summary>
    public string KeyVaultKey { get; set; } = "";

    /// <summary>When true (default), checks and creates the Blob container asynchronously during node startup if it
    /// does not exist (tolerating 403 when container-scoped RBAC grants blob access only). Set false to skip container
    /// existence checks completely.</summary>
    public bool CreateContainerIfNotExists { get; set; } = true;
}

/// <summary>Identity and deployment mode resolved by <see cref="BTDBNodeHosting.AddBTDBNode"/>, available before the
/// host is built (for example for telemetry resource attributes or configuration validation).</summary>
public sealed record BTDBNodeInfo(string ClusterId, string NodeId, bool IsCluster, string? PeerUrl,
    string DataDirectory);
